////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <algorithm>
#include <cmath>
#include <concepts>
#include <limits>
#include <type_traits>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/planner/expression/expression.hpp"
#include "t_digest.hpp"

namespace duckdb {
namespace {

struct ApproxQuantileState {
  duckdb_tdigest::TDigest* h;
  idx_t pos;
};

struct ApproxQuantileCoding {
  template<typename INPUT_TYPE, typename SAVE_TYPE>
  static SAVE_TYPE Encode(const INPUT_TYPE& input) {
    return Cast::template Operation<INPUT_TYPE, SAVE_TYPE>(input);
  }

  template<typename SAVE_TYPE, typename TARGET_TYPE>
  static bool Decode(const SAVE_TYPE& source, TARGET_TYPE& target) {
    // The result is approximate, so clamp instead of overflowing.
    if (TryCast::Operation(source, target, false)) {
      return true;
    } else if (source < 0) {
      target = NumericLimits<TARGET_TYPE>::Minimum();
    } else {
      target = NumericLimits<TARGET_TYPE>::Maximum();
    }
    return false;
  }

  template<typename TARGET_TYPE>
  static void DecodeAs(const LogicalType& type, double source,
                       TARGET_TYPE& target) {
    Decode(source, target);
    if constexpr (std::is_same_v<TARGET_TYPE, hugeint_t> ||
                  std::signed_integral<TARGET_TYPE>) {
      if (type.id() == LogicalTypeId::DECIMAL) {
        const auto largest = static_cast<TARGET_TYPE>(
          kPowersOfTen<TARGET_TYPE>[DecimalType::GetWidth(type)] -
          TARGET_TYPE{1});
        target =
          std::clamp(target, static_cast<TARGET_TYPE>(-largest), largest);
      }
    }
  }
};

template<>
double ApproxQuantileCoding::Encode(const dtime_tz_t& input) {
  return Encode<int64_t, double>(input.utc_micros());
}

template<>
bool ApproxQuantileCoding::Decode(const double& source, dtime_tz_t& target) {
  int64_t micros;
  const auto decoded = Decode<double, int64_t>(source, micros);
  target = Time::FromUTCMicros(micros);
  return decoded;
}

template<>
double ApproxQuantileCoding::Encode(const timestamp_t& input) {
  return Encode<int64_t, double>(input.value);
}

template<>
bool ApproxQuantileCoding::Decode(const double& source, timestamp_t& target) {
  const auto decoded = Decode<double, int64_t>(source, target.value);
  target.value = std::clamp(target.value, timestamp_t::ninfinity().value,
                            timestamp_t::infinity().value);
  return decoded;
}

struct ApproximateQuantileBindData : public FunctionData {
  ApproximateQuantileBindData() {}
  explicit ApproximateQuantileBindData(float quantile_p)
    : quantiles(1, quantile_p) {}

  explicit ApproximateQuantileBindData(std::vector<float> quantiles_p)
    : quantiles(std::move(quantiles_p)) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ApproximateQuantileBindData>(quantiles);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<ApproximateQuantileBindData>(other_p);
    //   return quantiles == other.quantiles;
    if (quantiles != other.quantiles) {
      return false;
    }
    return true;
  }

  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data_p,
                        const BoundAggregateFunction& function) {
    auto& bind_data = downCast<ApproximateQuantileBindData>(*bind_data_p);
    serializer.WriteProperty(100, "quantiles", bind_data.quantiles);
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function) {
    auto result = std::make_unique<ApproximateQuantileBindData>();
    deserializer.ReadProperty(100, "quantiles", result->quantiles);
    return std::move(result);
  }

  std::vector<float> quantiles;
};

struct ApproxQuantileOperation {
  // the digest and its buffers live in the aggregate's arena, so an aborted
  // query does not leak them
  static duckdb_tdigest::TDigest& Digest(ApproxQuantileState& state,
                                         ArenaAllocator& arena) {
    if (!state.h) {
      state.h = arena.Make<duckdb_tdigest::TDigest>(arena);
    }
    return *state.h;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    const auto value = ApproxQuantileCoding::Encode<INPUT_TYPE, double>(input);
    state.pos += Digest(state, unary_input.input.allocator)
                   .AddFinite(count, [value](idx_t) { return value; });
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    const auto value = ApproxQuantileCoding::Encode<INPUT_TYPE, double>(input);
    if (!std::isfinite(value)) {
      return;
    }
    Digest(state, unary_input.input.allocator).Add(value);
    state.pos++;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ClusteredOp(STATE& state, const INPUT_TYPE* inputs,
                          AggregateUnaryInput& unary_input, const sel_t* rows,
                          const SelectionVector& selection,
                          const ValidityMask& validity, idx_t begin,
                          idx_t end) {
    auto& arena = unary_input.input.allocator;
    const auto row_of = [&](idx_t i) {
      return selection.get_index(rows ? rows[i] : i);
    };
    const auto value_at = [&](idx_t row) {
      return ApproxQuantileCoding::Encode<INPUT_TYPE, double>(inputs[row]);
    };
    if (validity.CannotHaveNull()) {
      auto& digest = Digest(state, arena);
      if (!rows && !selection.IsSet()) {
        state.pos += digest.AddFinite(
          end - begin, [&](idx_t i) { return value_at(begin + i); });
      } else {
        state.pos += digest.AddFinite(
          end - begin, [&](idx_t i) { return value_at(row_of(begin + i)); });
      }
      return;
    }
    std::array<sel_t, 256> valid;
    for (idx_t block = begin; block < end; block += valid.size()) {
      const auto block_end = std::min<idx_t>(end, block + valid.size());
      idx_t count = 0;
      for (idx_t i = block; i < block_end; ++i) {
        const auto row = row_of(i);
        valid[count] = UnsafeNumericCast<sel_t>(row);
        count += validity.RowIsValidUnsafe(row);
      }
      if (count != 0) {
        state.pos += Digest(state, arena).AddFinite(count, [&](idx_t i) {
          return value_at(valid[i]);
        });
      }
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input_data) {
    if (source.pos == 0) {
      return;
    }
    D_ASSERT(source.h);
    auto& allocator = aggr_input_data.allocator;
    if (target.h && &target.h->Arena() != &allocator) {
      // Copied states can share a sink arena across partitions being combined
      // in parallel.
      target.h = allocator.Make<duckdb_tdigest::TDigest>(allocator, *target.h);
    }
    Digest(target, allocator).Merge(*source.h);
    target.pos += source.pos;
  }

  static bool IgnoreNull() { return true; }
};

struct ApproxQuantileScalarOperation : public ApproxQuantileOperation {
  template<typename TARGET_TYPE, typename STATE>
  static void Finalize(STATE& state, TARGET_TYPE& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.pos == 0) {
      finalize_data.ReturnNull();
      return;
    }
    D_ASSERT(state.h);
    D_ASSERT(finalize_data.input.bind_data);
    state.h->Compress();
    auto& bind_data =
      downCast<ApproximateQuantileBindData>(*finalize_data.input.bind_data);
    D_ASSERT(bind_data.quantiles.size() == 1);
    duckdb_tdigest::TDigest::QuantileReader quantile{*state.h};
    ApproxQuantileCoding::DecodeAs(finalize_data.result.GetType(),
                                   quantile(bind_data.quantiles[0]), target);
  }
};

template<typename CHILD_TYPE>
struct ApproxQuantileListOperation : public ApproxQuantileOperation {
  template<typename RESULT_TYPE, typename STATE>
  static void Finalize(STATE& state, RESULT_TYPE& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.pos == 0) {
      finalize_data.ReturnNull();
      return;
    }
    D_ASSERT(state.h);
    D_ASSERT(finalize_data.input.bind_data);
    state.h->Compress();
    auto& quantiles =
      downCast<ApproximateQuantileBindData>(*finalize_data.input.bind_data)
        .quantiles;
    auto& result = finalize_data.result;
    target = {ListVector::GetListSize(result), quantiles.size()};
    ListVector::Reserve(result, target.offset + target.length);
    auto values = FlatVector::GetDataMutable<CHILD_TYPE>(
      ListVector::GetChildMutable(result));
    const auto& type = ListType::GetChildType(result.GetType());
    duckdb_tdigest::TDigest::QuantileReader quantile{*state.h};
    for (idx_t i = 0; i < target.length; ++i) {
      ApproxQuantileCoding::DecodeAs(type, quantile(quantiles[i]),
                                     values[target.offset + i]);
    }
    ListVector::SetListSize(result, target.offset + target.length);
  }
};

//===--------------------------------------------------------------------===//
// State Export
//===--------------------------------------------------------------------===//
//! Exported state: STRUCT(count, min, max, centroids) - the value count, exact
//! min/max and the t-digest centroids.
LogicalType ApproxQuantileExportType() {
  child_list_t<LogicalType> centroid_children;
  centroid_children.emplace_back("mean", LogicalType::DOUBLE);
  centroid_children.emplace_back("weight", LogicalType::DOUBLE);

  child_list_t<LogicalType> children;
  children.emplace_back("count", LogicalType::UBIGINT);
  children.emplace_back("min", LogicalType::DOUBLE);
  children.emplace_back("max", LogicalType::DOUBLE);
  children.emplace_back(
    "centroids",
    LogicalType::LIST(LogicalType::STRUCT(std::move(centroid_children))));
  return LogicalType::STRUCT(std::move(children));
}

//! Rebuilds the quantile parameter (e.g. 0.5 or [0.25, 0.75]) from the bind
//! data so re-binding can supply it. param_type is the declared type of the
//! quantile argument.
Value ApproxQuantileParameterValue(const ApproximateQuantileBindData& bind_data,
                                   const LogicalType& param_type) {
  std::vector<Value> quantiles;
  for (auto& q : bind_data.quantiles) {
    quantiles.push_back(Value::FLOAT(q));
  }
  if (param_type.id() != LogicalTypeId::LIST &&
      param_type.id() != LogicalTypeId::ARRAY) {
    D_ASSERT(quantiles.size() == 1);
    return quantiles[0];
  }
  return Value::LIST(LogicalType::FLOAT, std::move(quantiles));
}

AggregateStateLayout ApproxQuantileGetStateType(AggregateLayoutInput& input) {
  auto& function = input.function;
  AggregateStateLayout layout;
  layout.type = ApproxQuantileExportType();
  layout.total_state_size = AlignValue<idx_t>(sizeof(ApproxQuantileState));
  if (input.bind_data && function.GetArguments().size() == 2) {
    // the quantile parameter must be a constant at bind time
    // (BindApproxQuantile folds it into the bind data) - record its value so
    // that re-binding the exported state can supply it and reconstruct the bind
    // data
    auto& bind_data = downCast<ApproximateQuantileBindData>(*input.bind_data);
    layout.constant_parameters.emplace(
      1, ApproxQuantileParameterValue(bind_data, function.GetArguments()[1]));
  }
  return layout;
}

//! The shape of the exported state: STRUCT(count, min, max, centroids
//! LIST(STRUCT(mean, weight)))
using APPROX_QUANTILE_EXPORT_TYPE =
  VectorStructType<uint64_t, double, double,
                   VectorListType<VectorStructType<double, double>>>;

void ApproxQuantileExportState(Vector& state_vector,
                               AggregateFinalizeInputData& aggr_input_data,
                               Vector& result, idx_t count, idx_t offset) {
  auto states = state_vector.Values<ApproxQuantileState*>();
  auto writer =
    FlatVector::Writer<APPROX_QUANTILE_EXPORT_TYPE>(result, count, offset);
  for (idx_t i = 0; i < count; i++) {
    auto& state = *states[i].GetValue();
    if (!state.h || state.pos == 0) {
      // no values have been added to this state - export NULL
      writer.WriteNull();
      continue;
    }
    // fold any unprocessed values into the centroids
    state.h->Compress();
    writer.WriteValue([&](auto& count_writer, auto& min_writer,
                          auto& max_writer, auto& centroids_writer) {
      count_writer.WriteValue(state.pos);
      min_writer.WriteValue(state.h->Min());
      max_writer.WriteValue(state.h->Max());
      const auto centroids = state.h->Centroids();
      idx_t centroid_idx = 0;
      for (auto& centroid_writer :
           centroids_writer.WriteList(centroids.size())) {
        auto& centroid = centroids[centroid_idx++];
        centroid_writer.WriteValue([&](auto& mean_writer, auto& weight_writer) {
          mean_writer.WriteValue(centroid.mean);
          weight_writer.WriteValue(centroid.weight);
        });
      }
    });
  }
}

void ApproxQuantileImportState(AggregateImportInputData& input) {
  const auto& layout = input.layout;
  const auto& input_vec = input.input_vec;
  const auto count = input_vec.size();
  const auto dest_buffer = input.dest_buffer;
  auto entries = input_vec.Values<APPROX_QUANTILE_EXPORT_TYPE>();
  for (idx_t i = 0; i < count; i++) {
    auto& state = *reinterpret_cast<ApproxQuantileState*>(
      dest_buffer + i * layout.total_state_size);
    state.h = nullptr;
    state.pos = 0;
    const auto entry = entries[i];
    if (!entry.IsValid()) {
      // NULL input - leave the state empty
      continue;
    }
    const auto count_entry = entry.template GetChildValue<0>();
    const auto min_entry = entry.template GetChildValue<1>();
    const auto max_entry = entry.template GetChildValue<2>();
    const auto centroid_list = entry.template GetChildValue<3>();
    if (!count_entry.IsValid() || !min_entry.IsValid() ||
        !max_entry.IsValid() || !centroid_list.IsValid()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG(
          "Invalid approx_quantile state - the state fields cannot be NULL"));
    }
    if (std::isnan(min_entry.GetValue()) || std::isnan(max_entry.GetValue())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Invalid approx_quantile state - min and max cannot be NaN"));
    }
    if (count_entry.GetValue() != 0 && centroid_list.GetListLength() == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid approx_quantile state - non-zero count "
                              "requires at least one centroid"));
    }
    std::vector<duckdb_tdigest::Centroid> centroids;
    centroids.reserve(centroid_list.GetListLength());
    double total_weight = 0;
    for (const auto centroid_entry : centroid_list.GetChildValues()) {
      const auto mean_entry = centroid_entry.template GetChildValue<0>();
      const auto weight_entry = centroid_entry.template GetChildValue<1>();
      if (!centroid_entry.IsValid() || !mean_entry.IsValid() ||
          !weight_entry.IsValid()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
          ERR_MSG(
            "Invalid approx_quantile state - the centroids cannot be NULL"));
      }
      const auto mean = mean_entry.GetValue();
      const auto weight = weight_entry.GetValue();
      if (std::isnan(mean) || !(weight > 0) || !std::isfinite(weight)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Invalid approx_quantile state - centroids must have a mean "
                  "and a positive finite weight"));
      }
      if (!centroids.empty() && mean < centroids.back().mean) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Invalid approx_quantile state - centroids "
                                "must be sorted by their mean"));
      }
      total_weight += weight;
      centroids.emplace_back(mean, weight);
    }
    if (!std::isfinite(total_weight)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid approx_quantile state - the total "
                              "centroid weight must be finite"));
    }
    state.pos = count_entry.GetValue();
    state.h = input.allocator.Make<duckdb_tdigest::TDigest>(
      input.allocator, centroids, min_entry.GetValue(), max_entry.GetValue());
  }
}

void SetApproxQuantileCallbacks(AggregateFunction& function) {
  function.SetSerializeCallback(ApproximateQuantileBindData::Serialize);
  function.SetDeserializeCallback(ApproximateQuantileBindData::Deserialize);
  function.SetStateExportCallbacks(ApproxQuantileGetStateType,
                                   ApproxQuantileExportState,
                                   ApproxQuantileImportState);
}

AggregateFunction GetApproxQuantileImplementation(const LogicalType& type,
                                                  bool is_list) {
  const auto make = [&]<typename T> {
    auto function =
      is_list
        ? AggregateFunction::UnaryAggregate<ApproxQuantileState, T,
                                            list_entry_t,
                                            ApproxQuantileListOperation<T>>(
            type, LogicalType::LIST(type))
        : AggregateFunction::UnaryAggregate<ApproxQuantileState, T, T,
                                            ApproxQuantileScalarOperation>(
            type, type);
    function.SetName("approx_quantile");
    SetApproxQuantileCallbacks(function);
    return function;
  };
  // Not binary comparable
  if (type == LogicalType::TIME_TZ) {
    return make.template operator()<dtime_tz_t>();
  }
  if (type.IsTimestamp()) {
    return make.template operator()<timestamp_t>();
  }
  return irs::Resolve<DecimalTypes::With<int8_t, float, double>>(
    type.InternalType(), make);
}

float CheckApproxQuantile(const Value& quantile_val) {
  if (quantile_val.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("APPROXIMATE QUANTILE parameter cannot be NULL"));
  }
  auto quantile = quantile_val.GetValue<float>();
  if (Value::IsNan(quantile)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("APPROXIMATE QUANTILE parameter cannot be NaN"));
  }
  if (quantile < 0 || quantile > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("APPROXIMATE QUANTILE can only take parameters in range [0, 1]"));
  }

  return quantile;
}

//! Binds the quantile parameter into the bind data. It stays part of the
//! expression tree, and the aggregate is handed it along with the input - the
//! update callbacks only consume the leading input argument
std::unique_ptr<FunctionData> BindApproxQuantile(
  BindAggregateFunctionInput& input) {
  auto quantile_val = input.GetNonNullConstant(1);

  std::vector<float> quantiles;
  switch (quantile_val.type().id()) {
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
      for (const auto& element_val : ListOrArrayChildren(quantile_val)) {
        quantiles.push_back(CheckApproxQuantile(element_val));
      }
      break;
    default:
      quantiles.push_back(CheckApproxQuantile(quantile_val));
      break;
  }

  return std::make_unique<ApproximateQuantileBindData>(quantiles);
}

//! Specialises the (stub) DECIMAL function to the implementation over the
//! DECIMAL's physical type. The implementation only declares the input
//! argument, so the quantile argument that BindApproxQuantile folded into the
//! bind data is restored afterwards.
void ReplaceApproxQuantileDecimal(BoundAggregateFunction& function,
                                  const LogicalType& type, bool is_list) {
  auto declared_arguments = function.GetArguments();
  function.ReplaceImplementation(
    GetApproxQuantileImplementation(type, is_list));
  for (idx_t i = function.GetArguments().size(); i < declared_arguments.size();
       i++) {
    function.GetArguments().push_back(declared_arguments[i]);
  }
}

std::unique_ptr<FunctionData> BindApproxQuantileDecimal(
  BindAggregateFunctionInput& input) {
  auto decimal_type = input.GetArguments()[0]->GetReturnType();
  auto bind_data = BindApproxQuantile(input);
  auto& function = input.GetBoundFunction();
  ReplaceApproxQuantileDecimal(
    function, decimal_type,
    function.GetReturnType().id() == LogicalTypeId::LIST);
  return bind_data;
}

std::unique_ptr<FunctionData> ApproxQuantileDecimalDeserialize(
  Deserializer& deserializer, BoundAggregateFunction& function) {
  auto bind_data =
    ApproximateQuantileBindData::Deserialize(deserializer, function);
  auto& return_type = deserializer.Get<const LogicalType&>();
  ReplaceApproxQuantileDecimal(function, function.GetArguments()[0],
                               return_type.id() == LogicalTypeId::LIST);
  return bind_data;
}

void AddApproxQuantileFunctions(AggregateFunctionSet& set, bool is_list) {
  const auto list_if_needed = [&](const LogicalType& type) {
    return is_list ? LogicalType::LIST(type) : type;
  };
  // stub function - the actual function is set during bind or deserialize
  AggregateFunction decimal({}, list_if_needed(LogicalTypeId::DECIMAL), nullptr,
                            nullptr, nullptr, nullptr, nullptr, nullptr,
                            BindApproxQuantileDecimal);
  decimal.GetSignature()
    .AddParameter("x", LogicalTypeId::DECIMAL)
    .AddParameter("pos", list_if_needed(LogicalType::FLOAT));
  decimal.SetSerializeCallback(ApproximateQuantileBindData::Serialize);
  decimal.SetDeserializeCallback(ApproxQuantileDecimalDeserialize);
  set.AddFunction(std::move(decimal));

  for (const LogicalTypeId type :
       {LogicalTypeId::TINYINT, LogicalTypeId::SMALLINT, LogicalTypeId::INTEGER,
        LogicalTypeId::BIGINT, LogicalTypeId::HUGEINT, LogicalTypeId::FLOAT,
        LogicalTypeId::DOUBLE, LogicalTypeId::DATE, LogicalTypeId::TIME,
        LogicalTypeId::TIME_NS, LogicalTypeId::TIME_TZ,
        LogicalTypeId::TIMESTAMP, LogicalTypeId::TIMESTAMP_SEC,
        LogicalTypeId::TIMESTAMP_MS, LogicalTypeId::TIMESTAMP_NS,
        LogicalTypeId::TIMESTAMP_TZ, LogicalTypeId::TIMESTAMP_TZ_NS}) {
    auto function = GetApproxQuantileImplementation(type, is_list);
    function.SetBindCallback(BindApproxQuantile);
    // temporarily push an argument so we can bind the actual quantile
    function.GetSignature().GetParameter(0).SetName("x");
    function.GetSignature().AddParameter("pos",
                                         list_if_needed(LogicalType::FLOAT));
    set.AddFunction(std::move(function));
  }
}

}  // namespace

AggregateFunctionSet ApproxQuantileFun::GetFunctions() {
  AggregateFunctionSet approx_quantile;
  AddApproxQuantileFunctions(approx_quantile, false);
  AddApproxQuantileFunctions(approx_quantile, true);
  return approx_quantile;
}

}  // namespace duckdb
