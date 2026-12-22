#include "iresearch/common/exception.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_parameter_expression.hpp"

#include <absl/strings/str_cat.h>


namespace duckdb {

namespace {

// length returns the number of unicode codepoints
struct StringLengthOperator {
	template <class TA, class TR>
	static inline TR Operation(const TA &input) {
		return Length<TA, TR>(input);
	}
};

struct GraphemeCountOperator {
	template <class TA, class TR>
	static inline TR Operation(const TA &input) {
		return GraphemeCount<TA, TR>(input);
	}
};

// strlen returns the size in bytes
struct StrLenOperator {
	template <class TA, class TR>
	static inline TR Operation(const TA &input) {
		return UnsafeNumericCast<TR>(input.GetSize());
	}
};

struct OctetLenOperator {
	template <class TA, class TR>
	static inline TR Operation(const TA &input) {
		return UnsafeNumericCast<TR>(Bit::OctetLength(input));
	}
};

// bitlen returns the size in bits
struct BitLenOperator {
	template <class TA, class TR>
	static inline TR Operation(const TA &input) {
		return UnsafeNumericCast<TR>(8 * input.GetSize());
	}
};

// bitstringlen returns the amount of bits in a bitstring
struct BitStringLenOperator {
	template <class TA, class TR>
	static inline TR Operation(const TA &input) {
		return UnsafeNumericCast<TR>(Bit::BitLength(input));
	}
};

template <bool COUNTS_CODEPOINTS>
std::unique_ptr<BaseStatistics> LengthPropagateStats(ClientContext &context, FunctionStatisticsInput &input) {
	auto &child_stats = input.child_stats;
	auto &expr = input.expr;
	D_ASSERT(child_stats.size() == 1);
	const bool can_contain_unicode = StringStats::CanContainUnicode(child_stats[0]);
	if (!can_contain_unicode) {
		expr.FunctionMutable().SetFunctionCallback(ScalarFunction::UnaryFunction<string_t, int64_t, StrLenOperator>);
	}
	if (!StringStats::HasMaxStringLength(child_stats[0])) {
		return nullptr;
	}

	// String stats are stored as byte length, so we need to convert to character length
	const auto max_length = NumericCast<int64_t>(StringStats::MaxStringLength(child_stats[0]));
	int64_t min_length = 0;
	auto min_string_length = StringStats::MinStringLength(child_stats[0]);
	if (min_string_length.IsValid()) {
		if (!can_contain_unicode) {
			// ASCII-only: the character count is exactly the byte count
			min_length = NumericCast<int64_t>(min_string_length.GetIndex());
		} else if (min_string_length.GetIndex() > 0) {
			if (COUNTS_CODEPOINTS) {
				// every codepoint takes at most four bytes
				min_length = NumericCast<int64_t>((min_string_length.GetIndex() + 3) / 4);
			} else {
				// a grapheme cluster can span arbitrarily many codepoints - no better bound exists
				min_length = 1;
			}
		}
	}
	auto result = NumericStats::CreateEmpty(expr.GetReturnType());
	NumericStats::SetMin(result, Value::BIGINT(min_length));
	NumericStats::SetMax(result, Value::BIGINT(max_length));
	result.CopyValidity(child_stats[0]);
	return result.ToUnique();
}

std::unique_ptr<BaseStatistics> StringSizePropagateStats(FunctionStatisticsInput &input, int64_t multiplier) {
	auto &child_stats = input.child_stats;
	auto &expr = input.expr;
	D_ASSERT(child_stats.size() == 1);
	if (!StringStats::HasMaxStringLength(child_stats[0])) {
		return nullptr;
	}

	int64_t min_length = 0;
	const auto min_string_length = StringStats::MinStringLength(child_stats[0]);
	if (min_string_length.IsValid()) {
		min_length = NumericCast<int64_t>(min_string_length.GetIndex()) * multiplier;
	}
	const auto max_length = NumericCast<int64_t>(StringStats::MaxStringLength(child_stats[0])) * multiplier;
	auto result = NumericStats::CreateEmpty(expr.GetReturnType());
	NumericStats::SetMin(result, Value::BIGINT(min_length));
	NumericStats::SetMax(result, Value::BIGINT(max_length));
	result.CopyValidity(child_stats[0]);
	return result.ToUnique();
}

std::unique_ptr<BaseStatistics> ByteLengthPropagateStats(ClientContext &, FunctionStatisticsInput &input) {
	return StringSizePropagateStats(input, /*multiplier=*/1);
}

std::unique_ptr<BaseStatistics> BitLengthPropagateStats(ClientContext &, FunctionStatisticsInput &input) {
	return StringSizePropagateStats(input, /*multiplier=*/8);
}

//------------------------------------------------------------------
// ARRAY / LIST LENGTH
//------------------------------------------------------------------
void ListLengthFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &input = args.data[0];
	D_ASSERT(input.GetType().id() == LogicalTypeId::LIST);
	UnaryExecutor::Execute<list_entry_t, int64_t>(
	    input, result, [](list_entry_t input) { return UnsafeNumericCast<int64_t>(input.length); });
}

void ArrayLengthFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &input = args.data[0];
	auto array_size = static_cast<int64_t>(ArrayType::GetSize(input.GetType()));
	auto validity_entries = input.Validity();

	if (!validity_entries.CanHaveNull()) {
		// for arrays the length is constant
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
		ConstantVector::GetData<int64_t>(result)[0] = array_size;
		FlatVector::SetSize(result, args.size());
		return;
	}
	// we need to inherit the null values of the parent
	auto result_data = FlatVector::Writer<int64_t>(result, args.size());
	for (idx_t r = 0; r < args.size(); r++) {
		if (!validity_entries.IsValid(r)) {
			result_data.WriteNull();
		} else {
			result_data.WriteValue(array_size);
		}
	}
}

std::unique_ptr<FunctionData> ArrayOrListLengthBind(BindScalarFunctionInput &input) {
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	if (arguments[0]->HasParameter() || arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
		throw ParameterNotResolvedException();
	}

	const auto &arg_type = arguments[0]->GetReturnType().id();
	if (arg_type == LogicalTypeId::ARRAY) {
		bound_function.SetFunctionCallback(ArrayLengthFunction);
	} else if (arg_type == LogicalTypeId::LIST) {
		bound_function.SetFunctionCallback(ListLengthFunction);
	} else {
		// Unreachable
		throw BinderException("length can only be used on arrays or lists");
	}
	bound_function.GetArguments()[0] = arguments[0]->GetReturnType();
	return nullptr;
}

//------------------------------------------------------------------
// ARRAY / LIST WITH DIMENSION
//------------------------------------------------------------------
void ListLengthBinaryFunction(DataChunk &args, ExpressionState &, Vector &result) {
	auto &input = args.data[0];
	auto &dim_vec = args.data[1];
	auto count = args.size();

	UnifiedVectorFormat input_data, dim_data;
	input.ToUnifiedFormat(input_data);
	dim_vec.ToUnifiedFormat(dim_data);

	auto *result_data = FlatVector::GetDataMutable<int64_t>(result);
	auto &result_validity = FlatVector::ValidityMutable(result);

	for (idx_t i = 0; i < count; i++) {
		auto input_idx = input_data.sel->get_index(i);
		auto dim_idx = dim_data.sel->get_index(i);

		if (!input_data.validity.RowIsValid(input_idx) || !dim_data.validity.RowIsValid(dim_idx)) {
			result_validity.SetInvalid(i);
			continue;
		}

		auto dim = UnifiedVectorFormat::GetData<int64_t>(dim_data)[dim_idx];
		if (dim <= 0) {
			result_validity.SetInvalid(i);
			continue;
		}

		// Walk down dim-1 levels of nesting to find the target list
		auto entry = UnifiedVectorFormat::GetData<list_entry_t>(input_data)[input_idx];
		Vector *current_vec = &input;
		bool valid = true;

		for (int64_t d = 1; d < dim; d++) {
			if (entry.length == 0) {
				valid = false;
				break;
			}
			// Descend into the first element of this list
			auto &child = ListVector::GetChildMutable(*current_vec);
			if (child.GetType().id() != LogicalTypeId::LIST || child.GetType().HasAlias()) {
				valid = false;
				break;
			}
			UnifiedVectorFormat child_data;
			child.ToUnifiedFormat(child_data);
			auto child_idx = child_data.sel->get_index(entry.offset);
			if (!child_data.validity.RowIsValid(child_idx)) {
				valid = false;
				break;
			}
			entry = UnifiedVectorFormat::GetData<list_entry_t>(child_data)[child_idx];
			current_vec = &child;
		}

		if (!valid || entry.length == 0) {
			result_validity.SetInvalid(i);
			continue;
		}
		result_data[i] = UnsafeNumericCast<int64_t>(entry.length);
	}
}

struct ArrayLengthBinaryFunctionData : public FunctionData {
	std::vector<int64_t> dimensions;

	std::unique_ptr<FunctionData> Copy() const override {
		auto copy = std::make_unique<ArrayLengthBinaryFunctionData>();
		copy->dimensions = dimensions;
		return std::move(copy);
	}

	bool Equals(const FunctionData &other) const override {
		auto &other_data = other.Cast<const ArrayLengthBinaryFunctionData>();
		return dimensions == other_data.dimensions;
	}
};

void ArrayLengthBinaryFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto arrays = args.data[0].Validity();
	const VectorIterator<int64_t> requested(args.data[1]);

	auto &expr = state.expr.Cast<BoundFunctionExpression>();
	auto &data = expr.BindInfo()->Cast<ArrayLengthBinaryFunctionData>();
	auto &dimensions = data.dimensions;
	auto max_dimension = static_cast<int64_t>(dimensions.size());

	const auto count = args.size();
	auto lengths = FlatVector::Writer<int64_t>(result, count);
	for (idx_t row = 0; row < count; row++) {
		if (!arrays.IsValid(row) || !requested[row].IsValid()) {
			lengths.WriteNull();
			continue;
		}
		const auto dimension = requested[row].GetValue();
		if (dimension < 1 || dimension > max_dimension) {
			throw OutOfRangeException(absl::StrCat("array_length dimension '", dimension,
			                                       "' out of range (min: '1', max: '", max_dimension, "')"));
		}
		lengths.WriteValue(dimensions[UnsafeNumericCast<idx_t>(dimension - 1)]);
	}
}

std::unique_ptr<FunctionData> ArrayOrListLengthBinaryBind(BindScalarFunctionInput &input) {
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	if (arguments[0]->HasParameter() || arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
		throw ParameterNotResolvedException();
	}
	auto type = arguments[0]->GetReturnType();
	if (type.id() == LogicalTypeId::ARRAY) {
		bound_function.GetArguments()[0] = type;
		bound_function.SetFunctionCallback(ArrayLengthBinaryFunction);

		// If the input is an array, the dimensions are constant, so we can calculate them at bind time
		std::vector<int64_t> dimensions;
		while (true) {
			if (type.id() == LogicalTypeId::ARRAY) {
				dimensions.push_back(UnsafeNumericCast<int64_t>(ArrayType::GetSize(type)));
				type = ArrayType::GetChildType(type);
			} else {
				break;
			}
		}
		auto data = std::make_unique<ArrayLengthBinaryFunctionData>();
		data->dimensions = dimensions;
		return std::move(data);

	} else if (type.id() == LogicalTypeId::LIST) {
		bound_function.SetFunctionCallback(ListLengthBinaryFunction);
		bound_function.GetArguments()[0] = ArrayType::ConvertToList(type);
		return nullptr;
	} else {
		// Unreachable
		throw BinderException("array_length can only be used on arrays or lists");
	}
}

} // namespace

ScalarFunctionSet LengthFun::GetFunctions() {
	ScalarFunctionSet length("length");

	ScalarFunction string_fun({}, LogicalType::BIGINT,
	                          ScalarFunction::UnaryFunction<string_t, int64_t, StringLengthOperator>, nullptr,
	                          LengthPropagateStats<true>);
	string_fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	length.AddFunction(string_fun);

	ScalarFunction bit_fun({}, LogicalType::BIGINT,
	                       ScalarFunction::UnaryFunction<string_t, int64_t, BitStringLenOperator>);
	bit_fun.GetSignature().AddParameter("bit", LogicalType::BIT);
	length.AddFunction(bit_fun);

	ScalarFunction list_fun({}, LogicalType::BIGINT, nullptr, ArrayOrListLengthBind);
	list_fun.GetSignature().AddParameter("list", LogicalType::LIST(LogicalType::ANY));
	length.AddFunction(list_fun);

	ScalarFunction blob_fun({}, LogicalType::BIGINT, ScalarFunction::UnaryFunction<string_t, int64_t, StrLenOperator>,
	                        nullptr, ByteLengthPropagateStats);
	blob_fun.GetSignature().AddParameter("blob", LogicalType::BLOB);
	length.AddFunction(blob_fun);

	return (length);
}

ScalarFunctionSet LengthGraphemeFun::GetFunctions() {
	ScalarFunctionSet length_grapheme("length_grapheme");
	ScalarFunction fun({}, LogicalType::BIGINT, ScalarFunction::UnaryFunction<string_t, int64_t, GraphemeCountOperator>,
	                   nullptr, LengthPropagateStats<false>);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	length_grapheme.AddFunction(fun);
	return (length_grapheme);
}

ScalarFunctionSet ArrayLengthFun::GetFunctions() {
	ScalarFunctionSet array_length("array_length");

	ScalarFunction unary({}, LogicalType::BIGINT, nullptr, ArrayOrListLengthBind);
	unary.GetSignature().AddParameter("list", LogicalType::LIST(LogicalType::ANY));
	array_length.AddFunction(unary);

	ScalarFunction binary({}, LogicalType::BIGINT, nullptr, ArrayOrListLengthBinaryBind);
	binary.GetSignature()
	    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
	    .AddParameter("dimension", LogicalType::BIGINT);
	array_length.AddFunction(binary);

	array_length.SetFallible();
	return (array_length);
}

ScalarFunction StrlenFun::GetFunction() {
	ScalarFunction fun("strlen", {}, LogicalType::BIGINT,
	                   ScalarFunction::UnaryFunction<string_t, int64_t, StrLenOperator>, nullptr,
	                   ByteLengthPropagateStats);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

ScalarFunctionSet BitLengthFun::GetFunctions() {
	ScalarFunctionSet bit_length("bit_length");

	ScalarFunction string_fun({}, LogicalType::BIGINT, ScalarFunction::UnaryFunction<string_t, int64_t, BitLenOperator>,
	                          nullptr, BitLengthPropagateStats);
	string_fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	bit_length.AddFunction(string_fun);

	ScalarFunction bit_fun({}, LogicalType::BIGINT,
	                       ScalarFunction::UnaryFunction<string_t, int64_t, BitStringLenOperator>);
	bit_fun.GetSignature().AddParameter("bit", LogicalType::BIT);
	bit_length.AddFunction(bit_fun);

	return (bit_length);
}

ScalarFunctionSet OctetLengthFun::GetFunctions() {
	// length for BLOB type
	ScalarFunctionSet octet_length("octet_length");

	ScalarFunction blob_fun({}, LogicalType::BIGINT, ScalarFunction::UnaryFunction<string_t, int64_t, StrLenOperator>,
	                        nullptr, ByteLengthPropagateStats);
	blob_fun.GetSignature().AddParameter("blob", LogicalType::BLOB);
	octet_length.AddFunction(blob_fun);

	ScalarFunction bitstring_fun({}, LogicalType::BIGINT,
	                             ScalarFunction::UnaryFunction<string_t, int64_t, OctetLenOperator>);
	bitstring_fun.GetSignature().AddParameter("bitstring", LogicalType::BIT);
	octet_length.AddFunction(bitstring_fun);

	return (octet_length);
}

} // namespace duckdb
