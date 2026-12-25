#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/core_functions/aggregate/holistic_functions.hpp"
#include "iresearch/core_functions/aggregate/sketch_blob.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/utils/quantile/collector.hpp"
#include "iresearch/utils/quantile/dd_digest.hpp"
#include "iresearch/utils/quantile/kll_digest.hpp"
#include "iresearch/utils/quantile/spline_digest.hpp"
#include "iresearch/utils/quantile/t_digest.hpp"

#include <absl/container/inlined_vector.h>

#include <array>
#include <concepts>
#include <span>
#include <type_traits>

namespace duckdb {

namespace {

using irs::quantile::ZonedTime;

struct ApproxQuantileSpline {
	static constexpr const char *NAME = "approx_quantile";
	static constexpr bool ANY_TYPE = true;
	template <class KEY>
	using Digest = irs::quantile::SplineDigest<KEY>;
};

struct ApproxQuantileKll {
	static constexpr const char *NAME = "approx_quantile_kll";
	static constexpr bool ANY_TYPE = true;
	template <class KEY>
	using Digest = irs::quantile::KllDigest<KEY>;
};

struct ApproxQuantileDd {
	static constexpr const char *NAME = "approx_quantile_dd";
	static constexpr bool ANY_TYPE = false;
	template <class KEY>
	using Digest = irs::quantile::DdDigest<KEY>;
};

struct ApproxQuantileTDigest {
	static constexpr const char *NAME = "approx_quantile_tdigest";
	static constexpr bool ANY_TYPE = false;
	template <class KEY>
	using Digest = irs::quantile::TDigest<KEY>;
};

template <class T>
struct ApproxQuantileCoding {
	using Key = std::conditional_t<std::same_as<T, int8_t> || std::same_as<T, int16_t>, int32_t, T>;

	static Key Encode(T value) {
		return value;
	}
	static T Decode(Key key) {
		return static_cast<T>(key);
	}
	static bool IsCounted(T value) {
		if constexpr (std::floating_point<T>) {
			return Value::IsFinite(value);
		} else {
			return true;
		}
	}
};

template <>
struct ApproxQuantileCoding<dtime_tz_t> {
	using Key = ZonedTime;

	static Key Encode(dtime_tz_t value) {
		return ZonedTime {value.sort_key()};
	}
	static dtime_tz_t Decode(Key key) {
		const auto sort_key = static_cast<uint64_t>(key);
		const auto offset = dtime_tz_t::decode_offset(sort_key);
		const auto shift = dtime_tz_t::encode_offset(offset) * dtime_tz_t::OFFSET_MICROS;
		return dtime_tz_t(dtime_t(dtime_tz_t::decode_micros(sort_key) - static_cast<int64_t>(shift)), offset);
	}
	static bool IsCounted(dtime_tz_t) {
		return true;
	}
};

template <class KEY>
constexpr uint8_t ApproxQuantileFormat() {
	if constexpr (std::same_as<KEY, int32_t>) {
		return 1;
	} else if constexpr (std::same_as<KEY, int64_t>) {
		return 2;
	} else if constexpr (std::same_as<KEY, hugeint_t>) {
		return 3;
	} else if constexpr (std::same_as<KEY, float>) {
		return 4;
	} else if constexpr (std::same_as<KEY, double>) {
		return 5;
	} else {
		static_assert(std::same_as<KEY, ZonedTime>);
		return 6;
	}
}

struct ApproximateQuantileBindData : public FunctionData {
	ApproximateQuantileBindData() {
	}
	explicit ApproximateQuantileBindData(std::vector<float> quantiles_p) : quantiles(std::move(quantiles_p)) {
	}

	std::unique_ptr<FunctionData> Copy() const final {
		return std::make_unique<ApproximateQuantileBindData>(quantiles);
	}

	bool Equals(const FunctionData &other_p) const final {
		return quantiles == other_p.Cast<ApproximateQuantileBindData>().quantiles;
	}

	static void Serialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data_p,
	                      const BoundAggregateFunction &function) {
		auto &bind_data = bind_data_p->Cast<ApproximateQuantileBindData>();
		serializer.WriteProperty(100, "quantiles", bind_data.quantiles);
	}

	static std::unique_ptr<FunctionData> Deserialize(Deserializer &deserializer, BoundAggregateFunction &function) {
		auto result = std::make_unique<ApproximateQuantileBindData>();
		deserializer.ReadProperty(100, "quantiles", result->quantiles);
		return std::move(result);
	}

	std::vector<float> quantiles;
};

template <class T, bool LIST>
struct ApproxQuantileOperation {
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		target.Merge(source, input.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE, input.allocator);
	}

	template <class RESULT_TYPE, class STATE>
	static void Finalize(STATE &state, RESULT_TYPE &target, AggregateFinalizeData &finalize_data) {
		using CODING = ApproxQuantileCoding<T>;
		if (state.Empty()) {
			finalize_data.ReturnNull();
			return;
		}
		D_ASSERT(finalize_data.input.bind_data);
		const auto &quantiles = finalize_data.input.bind_data->template Cast<ApproximateQuantileBindData>().quantiles;
		absl::InlinedVector<typename CODING::Key, 8> keys(quantiles.size());
		if (!quantiles.empty()) {
			state.Quantiles(quantiles, keys.data());
		}
		if constexpr (LIST) {
			target.offset = ListVector::GetListSize(finalize_data.result);
			target.length = keys.size();
			ListVector::Reserve(finalize_data.result, target.offset + target.length);
			const auto values =
			    FlatVector::GetDataMutable<T>(ListVector::GetChildMutable(finalize_data.result)) + target.offset;
			for (idx_t i = 0; i < keys.size(); i++) {
				values[i] = CODING::Decode(keys[i]);
			}
			ListVector::SetListSize(finalize_data.result, target.offset + target.length);
		} else {
			D_ASSERT(keys.size() == 1);
			target = CODING::Decode(keys[0]);
		}
	}

	static bool IgnoreNull() {
		return true;
	}
};

template <class T, class STATE>
void ApproxQuantileUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t, Vector &state_vector,
                          idx_t count) {
	using CODING = ApproxQuantileCoding<T>;
	UnifiedVectorFormat input;
	UnifiedVectorFormat states;
	inputs[0].ToUnifiedFormat(input);
	state_vector.ToUnifiedFormat(states);
	const auto values = UnifiedVectorFormat::GetData<T>(input);
	const auto state_data = UnifiedVectorFormat::GetData<STATE *>(states);
	auto &arena = aggr_input_data.allocator;
	for (idx_t i = 0; i < count; i++) {
		const auto at = input.sel->get_index(i);
		if (input.validity.RowIsValid(at) && CODING::IsCounted(values[at])) {
			state_data[states.sel->get_index(i)]->Add(CODING::Encode(values[at]), arena);
		}
	}
}

template <class T, class STATE>
void ApproxQuantileClusterUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t,
                                 const ClusteredAggr &clustered, idx_t count) {
	using CODING = ApproxQuantileCoding<T>;
	using KEY = typename CODING::Key;
	UnifiedVectorFormat input;
	inputs[0].ToUnifiedFormat(input);
	const auto values = UnifiedVectorFormat::GetData<T>(input);
	auto &arena = aggr_input_data.allocator;
	std::array<KEY, STANDARD_VECTOR_SIZE> keys;
	for (const auto &run : clustered.runs()) {
		auto &state = *reinterpret_cast<STATE *>(run.state);
		if constexpr (std::same_as<T, KEY> && !std::floating_point<T>) {
			if (!run.sel && !input.sel->IsSet() && input.validity.CannotHaveNull()) {
				state.Add(std::span<const KEY> {values, run.count}, arena);
				continue;
			}
		}
		idx_t kept = 0;
		for (idx_t i = 0; i < run.count; i++) {
			const auto at = input.sel->get_index(run.sel ? run.sel[i] : i);
			keys[kept] = CODING::Encode(values[at]);
			kept += input.validity.RowIsValid(at) && CODING::IsCounted(values[at]);
		}
		state.Add(std::span<const KEY> {keys}.first(kept), arena);
	}
}

//===--------------------------------------------------------------------===//
// State Export
//===--------------------------------------------------------------------===//
//! Rebuilds the quantile parameter (e.g. 0.5 or [0.25, 0.75]) from the bind data so re-binding can supply it.
//! param_type is the declared type of the quantile argument.
Value ApproxQuantileParameterValue(const ApproximateQuantileBindData &bind_data, const LogicalType &param_type) {
	std::vector<Value> quantiles;
	for (auto &q : bind_data.quantiles) {
		quantiles.push_back(Value::FLOAT(q));
	}
	if (param_type.id() != LogicalTypeId::LIST && param_type.id() != LogicalTypeId::ARRAY) {
		D_ASSERT(quantiles.size() == 1);
		return quantiles[0];
	}
	return Value::LIST(LogicalType::FLOAT, std::move(quantiles));
}

template <class STATE>
AggregateStateLayout ApproxQuantileGetStateType(AggregateLayoutInput &input) {
	auto &function = input.function;
	AggregateStateLayout layout(LogicalType::BLOB, AlignValue<idx_t>(sizeof(STATE)));
	if (input.bind_data && function.GetArguments().size() == 2) {
		// the quantile parameter must be a constant at bind time (BindApproxQuantile folds it into the bind data) -
		// record its value so that re-binding the exported state can supply it and reconstruct the bind data
		auto &bind_data = input.bind_data->Cast<ApproximateQuantileBindData>();
		layout.constant_parameters.emplace(1, ApproxQuantileParameterValue(bind_data, function.GetArguments()[1]));
	}
	return layout;
}

template <class STATE>
void ApproxQuantileExportState(Vector &state_vector, AggregateFinalizeInputData &, Vector &result, idx_t count,
                               idx_t offset) {
	const auto states = state_vector.Values<STATE *>();
	auto writer = FlatVector::Writer<string_t>(result, count, offset);
	for (idx_t i = 0; i < count; i++) {
		auto &state = *states[i].GetValue();
		if (state.Empty()) {
			writer.WriteNull();
			continue;
		}
		SketchWriter blob(ApproxQuantileFormat<typename STATE::Value>());
		state.Write(blob);
		writer.WriteValue(string_t(blob.Bytes()));
	}
}

template <class STATE>
void ApproxQuantileImportState(AggregateImportInputData &input) {
	const auto count = input.input_vec.size();
	const auto entries = input.input_vec.Values<string_t>();
	for (idx_t i = 0; i < count; i++) {
		auto &state = *new (input.dest_buffer + i * input.layout.total_state_size) STATE();
		const auto entry = entries[i];
		if (!entry.IsValid()) {
			continue;
		}
		SketchReader reader(entry.GetValue(), ApproxQuantileFormat<typename STATE::Value>());
		state.Read(reader, input.allocator);
		reader.Finish();
	}
}

//===--------------------------------------------------------------------===//
// Functions
//===--------------------------------------------------------------------===//
template <class FUNCTION>
AggregateFunction VisitApproxQuantileType(const LogicalType &type, FUNCTION &&function) {
	if (type.id() == LogicalTypeId::TIME_TZ) {
		return function.template operator()<dtime_tz_t>();
	}
	switch (type.InternalType()) {
	case PhysicalType::INT8:
		return function.template operator()<int8_t>();
	case PhysicalType::INT16:
		return function.template operator()<int16_t>();
	case PhysicalType::INT32:
		return function.template operator()<int32_t>();
	case PhysicalType::INT64:
		return function.template operator()<int64_t>();
	case PhysicalType::INT128:
		return function.template operator()<hugeint_t>();
	case PhysicalType::FLOAT:
		return function.template operator()<float>();
	case PhysicalType::DOUBLE:
		return function.template operator()<double>();
	default:
		throw InternalException("Unimplemented approximate quantile aggregate");
	}
}

template <class SKETCH, bool LIST>
AggregateFunction MakeApproxQuantile(const LogicalType &type) {
	return VisitApproxQuantileType(type, [&]<class T>() -> AggregateFunction {
		using KEY = typename ApproxQuantileCoding<T>::Key;
		if constexpr (!SKETCH::ANY_TYPE && !irs::quantile::kInterpolates<KEY>) {
			throw InternalException("Unimplemented approximate quantile aggregate");
		} else {
			using STATE = irs::quantile::Collector<KEY, typename SKETCH::template Digest<KEY>>;
			using OP = ApproxQuantileOperation<T, LIST>;
			using RESULT_TYPE = std::conditional_t<LIST, list_entry_t, T>;
			AggregateFunction function({type}, LIST ? LogicalType::LIST(type) : type,
			                           AggregateFunction::StateSize<STATE>,
			                           AggregateFunction::StateInitialize<STATE, OP>, ApproxQuantileUpdate<T, STATE>,
			                           AggregateFunction::StateCombine<STATE, OP>,
			                           AggregateFunction::StateFinalize<STATE, RESULT_TYPE, OP>,
			                           FunctionNullHandling::DEFAULT_NULL_HANDLING,
			                           ApproxQuantileClusterUpdate<T, STATE>);
			function.SetName(SKETCH::NAME);
			function.SetSerializeCallback(ApproximateQuantileBindData::Serialize);
			function.SetDeserializeCallback(ApproximateQuantileBindData::Deserialize);
			function.SetStateExportCallbacks(ApproxQuantileGetStateType<STATE>, ApproxQuantileExportState<STATE>,
			                                 ApproxQuantileImportState<STATE>);
			return function;
		}
	});
}

float CheckApproxQuantile(const Value &quantile_val) {
	if (quantile_val.IsNull()) {
		throw BinderException("APPROXIMATE QUANTILE parameter cannot be NULL");
	}
	auto quantile = quantile_val.GetValue<float>();
	if (Value::IsNan(quantile)) {
		throw BinderException("APPROXIMATE QUANTILE parameter cannot be NaN");
	}
	if (quantile < 0 || quantile > 1) {
		throw BinderException("APPROXIMATE QUANTILE can only take parameters in range [0, 1]");
	}

	return quantile;
}

//! Binds the quantile parameter into the bind data. It stays part of the expression tree, and the aggregate is
//! handed it along with the input - the update callbacks only consume the leading input argument
std::unique_ptr<FunctionData> BindApproxQuantile(BindAggregateFunctionInput &input) {
	auto quantile_val = input.GetNonNullConstant(1);

	std::vector<float> quantiles;
	switch (quantile_val.type().id()) {
	case LogicalTypeId::LIST:
		for (const auto &element_val : ListValue::GetChildren(quantile_val)) {
			quantiles.push_back(CheckApproxQuantile(element_val));
		}
		break;
	case LogicalTypeId::ARRAY:
		for (const auto &element_val : ArrayValue::GetChildren(quantile_val)) {
			quantiles.push_back(CheckApproxQuantile(element_val));
		}
		break;
	default:
		quantiles.push_back(CheckApproxQuantile(quantile_val));
		break;
	}

	return std::make_unique<ApproximateQuantileBindData>(std::move(quantiles));
}

//! Specialises the (stub) DECIMAL function to the implementation over the DECIMAL's physical type. The implementation
//! only declares the input argument, so the quantile argument that BindApproxQuantile folded into the bind data is
//! restored afterwards.
void ReplaceApproxQuantileDecimal(BoundAggregateFunction &function, const AggregateFunction &implementation) {
	auto declared_arguments = function.GetArguments();
	function.ReplaceImplementation(implementation);
	for (idx_t i = function.GetArguments().size(); i < declared_arguments.size(); i++) {
		function.GetArguments().push_back(declared_arguments[i]);
	}
}

template <class SKETCH, bool LIST>
std::unique_ptr<FunctionData> BindApproxQuantileDecimal(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	auto decimal_type = arguments[0]->GetReturnType();
	auto bind_data = BindApproxQuantile(input);
	ReplaceApproxQuantileDecimal(function, MakeApproxQuantile<SKETCH, LIST>(decimal_type));
	return bind_data;
}

template <class SKETCH>
std::unique_ptr<FunctionData> ApproxQuantileDecimalDeserialize(Deserializer &deserializer,
                                                               BoundAggregateFunction &function) {
	auto bind_data = ApproximateQuantileBindData::Deserialize(deserializer, function);
	auto &return_type = deserializer.Get<const LogicalType &>();
	const auto decimal_type = function.GetArguments()[0];
	if (return_type.id() == LogicalTypeId::LIST) {
		ReplaceApproxQuantileDecimal(function, MakeApproxQuantile<SKETCH, true>(decimal_type));
	} else {
		ReplaceApproxQuantileDecimal(function, MakeApproxQuantile<SKETCH, false>(decimal_type));
	}
	return bind_data;
}

template <class SKETCH, bool LIST>
AggregateFunction GetApproxQuantile(const LogicalType &type) {
	const auto position_type =
	    LIST ? LogicalType::LIST(LogicalType::FLOAT) : LogicalType(LogicalType::FLOAT);
	if (type.id() == LogicalTypeId::DECIMAL) {
		// stub function - the actual function is set during bind or deserialize
		AggregateFunction fun({}, LIST ? LogicalType::LIST(type) : type, nullptr, nullptr, nullptr, nullptr, nullptr,
		                      nullptr, BindApproxQuantileDecimal<SKETCH, LIST>);
		fun.GetSignature().AddParameter("x", type).AddParameter("pos", position_type);
		fun.SetSerializeCallback(ApproximateQuantileBindData::Serialize);
		fun.SetDeserializeCallback(ApproxQuantileDecimalDeserialize<SKETCH>);
		return fun;
	}
	auto fun = MakeApproxQuantile<SKETCH, LIST>(type);
	fun.SetBindCallback(BindApproxQuantile);
	// temporarily push an argument so we can bind the actual quantile
	fun.GetSignature().GetParameter(0).SetName("x");
	fun.GetSignature().AddParameter("pos", position_type);
	return fun;
}

template <class SKETCH>
AggregateFunctionSet GetApproxQuantiles() {
	static constexpr LogicalTypeId TYPES[] = {
	    LogicalTypeId::DECIMAL,         LogicalTypeId::TINYINT,      LogicalTypeId::SMALLINT,
	    LogicalTypeId::INTEGER,         LogicalTypeId::BIGINT,       LogicalTypeId::HUGEINT,
	    LogicalTypeId::FLOAT,           LogicalTypeId::DOUBLE,       LogicalTypeId::DATE,
	    LogicalTypeId::TIME,            LogicalTypeId::TIME_NS,      LogicalTypeId::TIME_TZ,
	    LogicalTypeId::TIMESTAMP,       LogicalTypeId::TIMESTAMP_SEC, LogicalTypeId::TIMESTAMP_MS,
	    LogicalTypeId::TIMESTAMP_NS,    LogicalTypeId::TIMESTAMP_TZ, LogicalTypeId::TIMESTAMP_TZ_NS,
	};
	AggregateFunctionSet functions;
	const auto add = [&]<bool LIST>() {
		for (const auto type : TYPES) {
			if (SKETCH::ANY_TYPE || type != LogicalTypeId::TIME_TZ) {
				functions.AddFunction(GetApproxQuantile<SKETCH, LIST>(type));
			}
		}
	};
	add.template operator()<false>();
	add.template operator()<true>();
	return functions;
}

} // namespace

AggregateFunctionSet ApproxQuantileFun::GetFunctions() {
	return GetApproxQuantiles<ApproxQuantileSpline>();
}

AggregateFunctionSet ApproxQuantileKllFun::GetFunctions() {
	return GetApproxQuantiles<ApproxQuantileKll>();
}

AggregateFunctionSet ApproxQuantileDdFun::GetFunctions() {
	return GetApproxQuantiles<ApproxQuantileDd>();
}

AggregateFunctionSet ApproxQuantileTdigestFun::GetFunctions() {
	return GetApproxQuantiles<ApproxQuantileTDigest>();
}

} // namespace duckdb
