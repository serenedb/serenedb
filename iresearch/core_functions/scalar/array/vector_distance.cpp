#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/core_functions/scalar/array_functions.hpp"
#include "iresearch/core_functions/scalar/list_functions.hpp"
#include "iresearch/core_functions/array_kernels.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/storage/statistics/array_stats.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

static const Identifier &BoundFunctionName(ExpressionState &state) {
	const auto &lstate = state.Cast<ExecuteFunctionState>();
	return lstate.expr.Cast<BoundFunctionExpression>().Function().GetName();
}

static void ThrowNullElements(const Identifier &func_name, const char *argument) {
	throw InvalidInputException(
	    absl::StrCat(SQLIdentifier::ToString(func_name), ": ", argument, " can not contain NULL values"));
}

template <class TYPE, class OP>
static void ListBinaryFold(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &func_name = BoundFunctionName(state);

	auto &lhs_vec = args.data[0];
	auto &rhs_vec = args.data[1];

	const auto lhs_count = ListVector::GetListSize(lhs_vec);
	const auto rhs_count = ListVector::GetListSize(rhs_vec);

	auto &lhs_child = ListVector::GetChildMutable(lhs_vec);
	auto &rhs_child = ListVector::GetChildMutable(rhs_vec);

	lhs_child.Flatten();
	rhs_child.Flatten();

	if (!FlatVector::ValidityMutable(lhs_child).CheckAllValid(lhs_count)) {
		ThrowNullElements(func_name, "left argument");
	}
	if (!FlatVector::ValidityMutable(rhs_child).CheckAllValid(rhs_count)) {
		ThrowNullElements(func_name, "right argument");
	}

	auto lhs_data = FlatVector::GetData<TYPE>(lhs_child);
	auto rhs_data = FlatVector::GetData<TYPE>(rhs_child);

	BinaryExecutor::Execute<list_entry_t, list_entry_t, TYPE>(
	    lhs_vec, rhs_vec, result, [&](const list_entry_t &left, const list_entry_t &right) -> std::optional<TYPE> {
		    if (left.length != right.length) {
			    throw InvalidInputException(
			        "%s: list dimensions must be equal, got left length '%d' and right length '%d'",
			        SQLIdentifier::ToString(func_name), left.length, right.length);
		    }
		    if (!OP::ALLOW_EMPTY && left.length == 0) {
			    return std::nullopt;
		    }
		    return OP::Operation(lhs_data + left.offset, rhs_data + right.offset, left.length);
	    });
}

static bool TakesOtherArgumentType(const Expression &argument) {
	const auto type = ExpressionBinder::GetExpressionReturnType(argument);
	return type.IsUnknown() || type.id() == LogicalTypeId::STRING_LITERAL;
}

static std::unique_ptr<FunctionData> ArrayBinaryBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	const auto &lhs_type = arguments[0]->GetReturnType();
	const auto &rhs_type = arguments[1]->GetReturnType();

	if (lhs_type.IsUnknown() && rhs_type.IsUnknown()) {
		bound_function.GetArguments()[0] = rhs_type;
		bound_function.GetArguments()[1] = lhs_type;
		bound_function.SetReturnType(LogicalType::UNKNOWN);
		return nullptr;
	}

	bound_function.GetArguments()[0] = TakesOtherArgumentType(*arguments[0]) ? rhs_type : lhs_type;
	bound_function.GetArguments()[1] = TakesOtherArgumentType(*arguments[1]) ? lhs_type : rhs_type;

	if (bound_function.GetArguments()[0].id() != LogicalTypeId::ARRAY ||
	    bound_function.GetArguments()[1].id() != LogicalTypeId::ARRAY) {
		throw InvalidInputException(absl::StrCat(SQLIdentifier::ToString(bound_function.GetName()),
		                                         ": Arguments must be arrays of FLOAT or DOUBLE"));
	}

	const auto lhs_size = ArrayType::GetSize(bound_function.GetArguments()[0]);
	const auto rhs_size = ArrayType::GetSize(bound_function.GetArguments()[1]);

	if (lhs_size != rhs_size) {
		throw BinderException("%s: Array arguments must be of the same size",
		                      SQLIdentifier::ToString(bound_function.GetName()));
	}

	const auto &lhs_element_type = ArrayType::GetChildType(bound_function.GetArguments()[0]);
	const auto &rhs_element_type = ArrayType::GetChildType(bound_function.GetArguments()[1]);

	LogicalType common_type;
	if (!LogicalType::TryGetMaxLogicalType(context, lhs_element_type, rhs_element_type, common_type)) {
		throw BinderException("%s: Cannot infer common element type (left = '%s', right = '%s')",
		                      SQLIdentifier::ToString(bound_function.GetName()), lhs_element_type.ToString(),
		                      rhs_element_type.ToString());
	}

	if (common_type.id() != LogicalTypeId::FLOAT && common_type.id() != LogicalTypeId::DOUBLE) {
		throw BinderException("%s: Arguments must be arrays of FLOAT or DOUBLE",
		                      SQLIdentifier::ToString(bound_function.GetName()));
	}

	bound_function.GetArguments()[0] = LogicalType::ARRAY(common_type, lhs_size);
	bound_function.GetArguments()[1] = LogicalType::ARRAY(common_type, rhs_size);

	return nullptr;
}

template <class TYPE, class OP>
static void ArrayBinaryFold(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &func_name = BoundFunctionName(state);

	const auto count = args.size();
	auto &lhs_child = ArrayVector::GetChildMutable(args.data[0]);
	auto &rhs_child = ArrayVector::GetChildMutable(args.data[1]);

	const auto &lhs_child_validity = FlatVector::Validity(lhs_child);
	const auto &rhs_child_validity = FlatVector::Validity(rhs_child);

	UnifiedVectorFormat lhs_format;
	UnifiedVectorFormat rhs_format;

	args.data[0].ToUnifiedFormat(lhs_format);
	args.data[1].ToUnifiedFormat(rhs_format);

	auto lhs_data = FlatVector::GetData<TYPE>(lhs_child);
	auto rhs_data = FlatVector::GetData<TYPE>(rhs_child);
	auto res_data = FlatVector::GetDataMutable<TYPE>(result);

	const auto array_size = ArrayType::GetSize(args.data[0].GetType());
	D_ASSERT(array_size == ArrayType::GetSize(args.data[1].GetType()));

	for (idx_t i = 0; i < count; i++) {
		const auto lhs_idx = lhs_format.sel->get_index(i);
		const auto rhs_idx = rhs_format.sel->get_index(i);

		if (!lhs_format.validity.RowIsValid(lhs_idx) || !rhs_format.validity.RowIsValid(rhs_idx)) {
			FlatVector::SetNull(result, i, true);
			continue;
		}

		const auto left_offset = lhs_idx * array_size;
		if (!lhs_child_validity.CheckAllValid(left_offset + array_size, left_offset)) {
			ThrowNullElements(func_name, "left argument");
		}

		const auto right_offset = rhs_idx * array_size;
		if (!rhs_child_validity.CheckAllValid(right_offset + array_size, right_offset)) {
			ThrowNullElements(func_name, "right argument");
		}

		res_data[i] = OP::Operation(lhs_data + left_offset, rhs_data + right_offset, array_size);
	}

	if (count == 1) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

static auto ArrayBinaryFoldStats(ClientContext &context, FunctionStatisticsInput &input) -> std::unique_ptr<BaseStatistics> {
	const auto &lhs_stats = input.child_stats[0];
	const auto &rhs_stats = input.child_stats[1];
	auto new_stats = NumericStats::CreateUnknown(input.expr.GetReturnType());
	new_stats.CombineValidity(lhs_stats, rhs_stats);
	if (!lhs_stats.CanHaveNoNull() || !rhs_stats.CanHaveNoNull()) {
		new_stats.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
	}

	auto &lhs_child_stats = ArrayStats::GetChildStats(lhs_stats);
	auto &rhs_child_stats = ArrayStats::GetChildStats(rhs_stats);

	if (lhs_child_stats.CanHaveNull() || rhs_child_stats.CanHaveNull()) {
		return new_stats.ToUnique();
	}

	input.expr.FunctionMutable().GetProperties().SetErrorMode(FunctionErrors::CANNOT_ERROR);

	return new_stats.ToUnique();
}

template <class OP>
static ScalarFunctionSet BinaryFoldSet() {
	ScalarFunctionSet set;
	for (auto &type : LogicalType::Real()) {
		const auto is_float = type.id() == LogicalTypeId::FLOAT;

		const auto list = LogicalType::LIST(type);
		ScalarFunction list_fun({}, type, is_float ? ListBinaryFold<float, OP> : ListBinaryFold<double, OP>);
		list_fun.SetFallible();
		list_fun.GetSignature().AddParameter("list1", list).AddParameter("list2", list);
		set.AddFunction(list_fun);

		const auto array = LogicalType::ARRAY(type, optional_idx());
		ScalarFunction array_fun({}, type, is_float ? ArrayBinaryFold<float, OP> : ArrayBinaryFold<double, OP>,
		                         ArrayBinaryBind, ArrayBinaryFoldStats);
		array_fun.SetFallible();
		array_fun.GetSignature().AddParameter("array1", array).AddParameter("array2", array);
		set.AddFunction(array_fun);
	}
	return set;
}

template <class TYPE, class OP>
static void ListNorm(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &input = args.data[0];
	auto &child = ListVector::GetChildMutable(input);
	child.Flatten();
	if (!FlatVector::ValidityMutable(child).CheckAllValid(ListVector::GetListSize(input))) {
		ThrowNullElements(BoundFunctionName(state), "argument");
	}
	auto data = FlatVector::GetData<TYPE>(child);
	UnaryExecutor::Execute<list_entry_t, TYPE>(input, result, args.size(), [&](const list_entry_t &entry) {
		return OP::Operation(data + entry.offset, entry.length);
	});
}

template <class TYPE, class OP>
static void ArrayNorm(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &input = args.data[0];
	const auto count = args.size();
	auto &child = ArrayVector::GetChildMutable(input);
	const auto &child_validity = FlatVector::Validity(child);
	const auto array_size = ArrayType::GetSize(input.GetType());

	UnifiedVectorFormat format;
	input.ToUnifiedFormat(format);

	auto data = FlatVector::GetData<TYPE>(child);
	auto res_data = FlatVector::GetDataMutable<TYPE>(result);

	for (idx_t i = 0; i < count; i++) {
		const auto idx = format.sel->get_index(i);
		if (!format.validity.RowIsValid(idx)) {
			FlatVector::SetNull(result, i, true);
			continue;
		}
		const auto offset = idx * array_size;
		if (!child_validity.CheckAllValid(offset + array_size, offset)) {
			ThrowNullElements(BoundFunctionName(state), "argument");
		}
		res_data[i] = OP::Operation(data + offset, array_size);
	}

	if (count == 1) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

template <class TYPE, class OP>
static void ListNormalize(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &input = args.data[0];
	const auto count = args.size();
	auto &child = ListVector::GetChildMutable(input);
	child.Flatten();
	if (!FlatVector::ValidityMutable(child).CheckAllValid(ListVector::GetListSize(input))) {
		ThrowNullElements(BoundFunctionName(state), "argument");
	}

	UnifiedVectorFormat format;
	input.ToUnifiedFormat(format);
	auto entries = UnifiedVectorFormat::GetData<list_entry_t>(format);
	auto data = FlatVector::GetData<TYPE>(child);

	idx_t total = 0;
	for (idx_t i = 0; i < count; i++) {
		const auto idx = format.sel->get_index(i);
		if (format.validity.RowIsValid(idx)) {
			total += entries[idx].length;
		}
	}
	ListVector::Reserve(result, total);
	auto res_entries = FlatVector::GetDataMutable<list_entry_t>(result);
	auto res_data = FlatVector::GetDataMutable<TYPE>(ListVector::GetChildMutable(result));

	idx_t offset = 0;
	for (idx_t i = 0; i < count; i++) {
		const auto idx = format.sel->get_index(i);
		if (!format.validity.RowIsValid(idx)) {
			FlatVector::SetNull(result, i, true);
			continue;
		}
		const auto &entry = entries[idx];
		res_entries[i] = list_entry_t(offset, entry.length);
		OP::Operation(data + entry.offset, res_data + offset, entry.length);
		offset += entry.length;
	}
	ListVector::SetListSize(result, offset);

	if (count == 1) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

template <class TYPE, class OP>
static void ArrayNormalize(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &input = args.data[0];
	const auto count = args.size();
	auto &child = ArrayVector::GetChildMutable(input);
	const auto &child_validity = FlatVector::Validity(child);
	const auto array_size = ArrayType::GetSize(input.GetType());

	UnifiedVectorFormat format;
	input.ToUnifiedFormat(format);

	auto data = FlatVector::GetData<TYPE>(child);
	auto &res_child = ArrayVector::GetChildMutable(result);
	auto res_data = FlatVector::GetDataMutable<TYPE>(res_child);

	for (idx_t i = 0; i < count; i++) {
		const auto idx = format.sel->get_index(i);
		if (!format.validity.RowIsValid(idx)) {
			FlatVector::SetNull(result, i, true);
			continue;
		}
		const auto offset = idx * array_size;
		if (!child_validity.CheckAllValid(offset + array_size, offset)) {
			ThrowNullElements(BoundFunctionName(state), "argument");
		}
		OP::Operation(data + offset, res_data + i * array_size, array_size);
	}

	if (count == 1) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

static std::unique_ptr<FunctionData> ArrayNormalizeBind(BindScalarFunctionInput &input) {
	auto &bound_function = input.GetBoundFunction();
	bound_function.SetReturnType(input.GetArguments()[0]->GetReturnType());
	return nullptr;
}

template <class OP>
static ScalarFunctionSet NormSet() {
	ScalarFunctionSet set;
	for (auto &type : LogicalType::Real()) {
		const auto is_float = type.id() == LogicalTypeId::FLOAT;

		ScalarFunction list_fun({}, type, is_float ? ListNorm<float, OP> : ListNorm<double, OP>);
		list_fun.SetFallible();
		list_fun.GetSignature().AddParameter("list", LogicalType::LIST(type));
		set.AddFunction(list_fun);

		ScalarFunction array_fun({}, type, is_float ? ArrayNorm<float, OP> : ArrayNorm<double, OP>);
		array_fun.SetFallible();
		array_fun.GetSignature().AddParameter("array", LogicalType::ARRAY(type, optional_idx()));
		set.AddFunction(array_fun);
	}
	return set;
}

template <class OP>
static ScalarFunctionSet NormalizeSet() {
	ScalarFunctionSet set;
	for (auto &type : LogicalType::Real()) {
		const auto is_float = type.id() == LogicalTypeId::FLOAT;

		const auto list = LogicalType::LIST(type);
		ScalarFunction list_fun({}, list, is_float ? ListNormalize<float, OP> : ListNormalize<double, OP>);
		list_fun.SetFallible();
		list_fun.GetSignature().AddParameter("list", list);
		set.AddFunction(list_fun);

		const auto array = LogicalType::ARRAY(type, optional_idx());
		ScalarFunction array_fun({}, array, is_float ? ArrayNormalize<float, OP> : ArrayNormalize<double, OP>,
		                         ArrayNormalizeBind);
		array_fun.SetFallible();
		array_fun.GetSignature().AddParameter("array", array);
		set.AddFunction(array_fun);
	}
	return set;
}

template <typename TYPE>
static void MaxSimAccumulateImpl(const TYPE *query, idx_t query_count, const TYPE *doc, idx_t doc_count, idx_t dim,
                                 TYPE *best) {
	for (idx_t j = 0; j < doc_count; j++) {
		const auto vector = doc + j * dim;
		for (idx_t i = 0; i < query_count; i++) {
			const auto score = InnerProductOp::Operation(query + i * dim, vector, dim);
			if (score > best[i]) {
				best[i] = score;
			}
		}
	}
}

template <typename TYPE>
static TYPE MaxSimSumImpl(const TYPE *best, idx_t count) {
	TYPE sum = 0;
	for (idx_t i = 0; i < count; i++) {
		sum += best[i];
	}
	return sum;
}

IRS_NO_INLINE void MaxSimAccumulate(const float *query, idx_t query_count, const float *doc, idx_t doc_count,
                                      idx_t dim, float *best) {
	MaxSimAccumulateImpl(query, query_count, doc, doc_count, dim, best);
}

IRS_NO_INLINE void MaxSimAccumulate(const double *query, idx_t query_count, const double *doc, idx_t doc_count,
                                      idx_t dim, double *best) {
	MaxSimAccumulateImpl(query, query_count, doc, doc_count, dim, best);
}

IRS_NO_INLINE float MaxSimSum(const float *best, idx_t count) {
	return MaxSimSumImpl(best, count);
}

IRS_NO_INLINE double MaxSimSum(const double *best, idx_t count) {
	return MaxSimSumImpl(best, count);
}

template <typename TYPE>
static void ListOfArraysMaxSim(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &func_name = BoundFunctionName(state);

	auto &doc_vec = args.data[0];
	auto &query_vec = args.data[1];
	auto &doc_arrays = ListVector::GetChildMutable(doc_vec);
	auto &query_arrays = ListVector::GetChildMutable(query_vec);
	doc_arrays.Flatten();
	query_arrays.Flatten();

	const auto dim = ArrayType::GetSize(doc_arrays.GetType());
	D_ASSERT(dim == ArrayType::GetSize(query_arrays.GetType()));
	auto &doc_values = ArrayVector::GetChildMutable(doc_arrays);
	auto &query_values = ArrayVector::GetChildMutable(query_arrays);
	const auto &doc_array_validity = FlatVector::Validity(doc_arrays);
	const auto &query_array_validity = FlatVector::Validity(query_arrays);
	const auto &doc_value_validity = FlatVector::Validity(doc_values);
	const auto &query_value_validity = FlatVector::Validity(query_values);
	const auto doc_data = FlatVector::GetData<TYPE>(doc_values);
	const auto query_data = FlatVector::GetData<TYPE>(query_values);

	const auto all_valid = [dim](const ValidityMask &arrays, const ValidityMask &values, const list_entry_t &entry) {
		return arrays.CheckAllValid(entry.offset + entry.length, entry.offset) &&
		       values.CheckAllValid((entry.offset + entry.length) * dim, entry.offset * dim);
	};

	std::vector<TYPE> best;
	BinaryExecutor::Execute<list_entry_t, list_entry_t, TYPE>(
	    doc_vec, query_vec, result, [&](const list_entry_t &doc, const list_entry_t &query) -> std::optional<TYPE> {
		    if (doc.length == 0 || query.length == 0) {
			    return std::nullopt;
		    }
		    if (!all_valid(doc_array_validity, doc_value_validity, doc)) {
			    ThrowNullElements(func_name, "left argument");
		    }
		    if (!all_valid(query_array_validity, query_value_validity, query)) {
			    ThrowNullElements(func_name, "right argument");
		    }
		    best.assign(query.length, NumericLimits<TYPE>::Minimum());
		    MaxSimAccumulate(query_data + query.offset * dim, query.length, doc_data + doc.offset * dim, doc.length,
		                     dim, best.data());
		    return MaxSimSum(best.data(), query.length);
	    });
}

static bool IsListOfVectors(const LogicalType &type) {
	if (type.id() != LogicalTypeId::LIST) {
		return false;
	}
	const auto &vector = ListType::GetChildType(type);
	return vector.id() == LogicalTypeId::ARRAY || vector.id() == LogicalTypeId::LIST;
}

static const LogicalType &VectorElementType(const LogicalType &type) {
	const auto &vector = ListType::GetChildType(type);
	return vector.id() == LogicalTypeId::ARRAY ? ArrayType::GetChildType(vector) : ListType::GetChildType(vector);
}

static optional_idx VectorSize(const LogicalType &type) {
	const auto &vector = ListType::GetChildType(type);
	return vector.id() == LogicalTypeId::ARRAY ? optional_idx(ArrayType::GetSize(vector)) : optional_idx();
}

static std::unique_ptr<FunctionData> MaxSimBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	const auto &lhs_type = arguments[0]->GetReturnType();
	const auto &rhs_type = arguments[1]->GetReturnType();

	if (lhs_type.IsUnknown() && rhs_type.IsUnknown()) {
		bound_function.GetArguments()[0] = rhs_type;
		bound_function.GetArguments()[1] = lhs_type;
		bound_function.SetReturnType(LogicalType::UNKNOWN);
		return nullptr;
	}

	const auto takes_other = [](const Expression &argument) {
		const auto &type = argument.GetReturnType();
		return TakesOtherArgumentType(argument) || type.id() == LogicalTypeId::SQLNULL ||
		       (type.id() == LogicalTypeId::LIST && ListType::GetChildType(type).id() == LogicalTypeId::SQLNULL);
	};
	auto &types = bound_function.GetArguments();
	types[0] = takes_other(*arguments[0]) ? rhs_type : lhs_type;
	types[1] = takes_other(*arguments[1]) ? lhs_type : rhs_type;

	const auto invalid_type = [&] {
		throw InvalidInputException(absl::StrCat(SQLIdentifier::ToString(bound_function.GetName()),
		                                         ": Arguments must be lists of arrays of FLOAT or DOUBLE"));
	};
	if (!IsListOfVectors(types[0]) || !IsListOfVectors(types[1])) {
		invalid_type();
	}

	const auto lhs_size = VectorSize(types[0]);
	const auto rhs_size = VectorSize(types[1]);
	if (!lhs_size.IsValid() && !rhs_size.IsValid()) {
		invalid_type();
	}
	if (lhs_size.IsValid() && rhs_size.IsValid() && lhs_size.GetIndex() != rhs_size.GetIndex()) {
		throw BinderException("%s: Array arguments must be of the same size", SQLIdentifier::ToString(bound_function.GetName()));
	}
	const auto size = lhs_size.IsValid() ? lhs_size.GetIndex() : rhs_size.GetIndex();

	LogicalType common_type;
	if (!LogicalType::TryGetMaxLogicalType(context, VectorElementType(types[0]), VectorElementType(types[1]),
	                                       common_type)) {
		throw BinderException("%s: Cannot infer common element type (left = '%s', right = '%s')",
		                      SQLIdentifier::ToString(bound_function.GetName()), types[0].ToString(), types[1].ToString());
	}
	if (common_type.id() != LogicalTypeId::FLOAT && common_type.id() != LogicalTypeId::DOUBLE) {
		throw BinderException("%s: Arguments must be lists of arrays of FLOAT or DOUBLE",
		                      SQLIdentifier::ToString(bound_function.GetName()));
	}

	types[0] = LogicalType::LIST(LogicalType::ARRAY(common_type, size));
	types[1] = LogicalType::LIST(LogicalType::ARRAY(common_type, size));
	bound_function.SetReturnType(common_type);
	bound_function.SetFunctionCallback(common_type.id() == LogicalTypeId::FLOAT ? ListOfArraysMaxSim<float>
	                                                                            : ListOfArraysMaxSim<double>);
	return nullptr;
}

ScalarFunctionSet MaxsimFun::GetFunctions() {
	const auto vectors = LogicalType::LIST(LogicalType::ANY);
	ScalarFunction fun({}, LogicalType::FLOAT, ListOfArraysMaxSim<float>, MaxSimBind);
	fun.SetFallible();
	fun.GetSignature().AddParameter("document", vectors).AddParameter("query", vectors);
	return ScalarFunctionSet(fun);
}

ScalarFunctionSet L2DistanceFun::GetFunctions() {
	return BinaryFoldSet<DistanceOp>();
}

ScalarFunctionSet L2SqrDistanceFun::GetFunctions() {
	return BinaryFoldSet<DistanceSquaredOp>();
}

ScalarFunctionSet L1DistanceFun::GetFunctions() {
	return BinaryFoldSet<L1DistanceOp>();
}

ScalarFunctionSet InnerProductFun::GetFunctions() {
	return BinaryFoldSet<InnerProductOp>();
}

ScalarFunctionSet NegativeInnerProductFun::GetFunctions() {
	return BinaryFoldSet<NegativeInnerProductOp>();
}

ScalarFunctionSet CosineSimilarityFun::GetFunctions() {
	return BinaryFoldSet<CosineSimilarityOp>();
}

ScalarFunctionSet CosineDistanceFun::GetFunctions() {
	return BinaryFoldSet<CosineDistanceOp>();
}

ScalarFunctionSet L1NormFun::GetFunctions() {
	return NormSet<L1NormOp>();
}

ScalarFunctionSet L2NormFun::GetFunctions() {
	return NormSet<L2NormOp>();
}

ScalarFunctionSet L1NormalizeFun::GetFunctions() {
	return NormalizeSet<L1NormalizeOp>();
}

ScalarFunctionSet L2NormalizeFun::GetFunctions() {
	return NormalizeSet<L2NormalizeOp>();
}

ScalarFunctionSet ListDistanceFun::GetFunctions() {
	return L2DistanceFun::GetFunctions();
}

ScalarFunctionSet ArrayDistanceFun::GetFunctions() {
	return L2DistanceFun::GetFunctions();
}

ScalarFunctionSet ListInnerProductFun::GetFunctions() {
	return InnerProductFun::GetFunctions();
}

ScalarFunctionSet ArrayInnerProductFun::GetFunctions() {
	return InnerProductFun::GetFunctions();
}

ScalarFunctionSet ListNegativeInnerProductFun::GetFunctions() {
	return NegativeInnerProductFun::GetFunctions();
}

ScalarFunctionSet ArrayNegativeInnerProductFun::GetFunctions() {
	return NegativeInnerProductFun::GetFunctions();
}

ScalarFunctionSet ListCosineSimilarityFun::GetFunctions() {
	return CosineSimilarityFun::GetFunctions();
}

ScalarFunctionSet ArrayCosineSimilarityFun::GetFunctions() {
	return CosineSimilarityFun::GetFunctions();
}

ScalarFunctionSet ListCosineDistanceFun::GetFunctions() {
	return CosineDistanceFun::GetFunctions();
}

ScalarFunctionSet ArrayCosineDistanceFun::GetFunctions() {
	return CosineDistanceFun::GetFunctions();
}

} // namespace duckdb
