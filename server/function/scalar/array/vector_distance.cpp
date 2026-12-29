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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <span>

#include "iresearch/types/statistics/array.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/distance/array_kernels.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/list.hpp"
#include "server/function/scalar/array/functions.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

static const Identifier& BoundFunctionName(ExpressionState& state) {
  const auto& lstate = downCast<ExecuteFunctionState>(state);
  return downCast<BoundFunctionExpression>(lstate.expr).Function().GetName();
}

[[noreturn]] static void ThrowNullElements(const Identifier& func_name,
                                           const char* argument) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG(SQLIdentifier::ToString(func_name), ": ", argument,
                          " can not contain NULL values"));
}

namespace {

void CheckElementsRead(DataChunk& args, idx_t column,
                       const Identifier& func_name, const char* argument) {
  const auto& lists = args.data[column];
  const auto& elements = FlatVector::Validity(ListVector::GetChild(lists));
  if (elements.CheckAllValid(ListVector::GetListSize(lists))) {
    return;
  }
  const auto formats = args.ToUnifiedFormat();
  const auto arguments = std::span(formats.get(), args.ColumnCount());
  const auto entries =
    UnifiedVectorFormat::GetData<list_entry_t>(formats[column]);
  for (idx_t row = 0; row < args.size(); row++) {
    const bool is_read =
      absl::c_all_of(arguments, [&](const UnifiedVectorFormat& format) {
        return format.validity.RowIsValid(format.sel->get_index(row));
      });
    const auto& entry = entries[formats[column].sel->get_index(row)];
    if (is_read &&
        !elements.CheckAllValid(entry.offset + entry.length, entry.offset)) {
      ThrowNullElements(func_name, argument);
    }
  }
}

}  // namespace

template<typename TYPE, typename OP>
static void ListBinaryFold(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  const auto& func_name = BoundFunctionName(state);

  auto& lhs_vec = args.data[0];
  auto& rhs_vec = args.data[1];

  auto& lhs_child = ListVector::GetChildMutable(lhs_vec);
  auto& rhs_child = ListVector::GetChildMutable(rhs_vec);

  lhs_child.Flatten();
  rhs_child.Flatten();

  CheckElementsRead(args, 0, func_name, "left argument");
  CheckElementsRead(args, 1, func_name, "right argument");

  auto lhs_data = FlatVector::GetData<TYPE>(lhs_child);
  auto rhs_data = FlatVector::GetData<TYPE>(rhs_child);

  BinaryExecutor::Execute<list_entry_t, list_entry_t, TYPE>(
    lhs_vec, rhs_vec, result,
    [&](const list_entry_t& left,
        const list_entry_t& right) -> std::optional<TYPE> {
      if (left.length != right.length) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(SQLIdentifier::ToString(func_name),
                  ": list dimensions must be equal, got left length '",
                  left.length, "' and right length '", right.length, "'"));
      }
      if (!OP::ALLOW_EMPTY && left.length == 0) {
        return std::nullopt;
      }
      return OP::Operation(lhs_data + left.offset, rhs_data + right.offset,
                           left.length);
    });
}

static bool TakesOtherArgumentType(const Expression& argument) {
  const auto type = ExpressionBinder::GetExpressionReturnType(argument);
  return type.IsUnknown() || type.id() == LogicalTypeId::STRING_LITERAL;
}

static LogicalType BindVectorPair(BindScalarFunctionInput& input, bool multi) {
  auto& function = input.GetBoundFunction();
  auto& types = function.GetArguments();
  const auto& arguments = input.GetArguments();
  const auto& lhs = arguments[0]->GetReturnType();
  const auto& rhs = arguments[1]->GetReturnType();
  if (lhs.IsUnknown() && rhs.IsUnknown()) {
    types[0] = rhs;
    types[1] = lhs;
    function.SetReturnType(LogicalType::UNKNOWN);
    return LogicalType::UNKNOWN;
  }
  const auto takes_other = [multi](const Expression& argument) {
    const auto& type = argument.GetReturnType();
    return TakesOtherArgumentType(argument) ||
           (multi &&
            (type.id() == LogicalTypeId::SQLNULL ||
             (type.id() == LogicalTypeId::LIST &&
              ListType::GetChildType(type).id() == LogicalTypeId::SQLNULL)));
  };
  const auto shape = multi ? "lists of arrays" : "arrays";
  const auto invalid = [&] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(SQLIdentifier::ToString(function.GetName()),
              ": Arguments must be ", shape, " of FLOAT or DOUBLE"));
  };
  optional_idx size;
  const auto element = [&](const LogicalType& type) -> const LogicalType& {
    if (multi && type.id() != LogicalTypeId::LIST) {
      invalid();
    }
    const auto& vector = multi ? ListType::GetChildType(type) : type;
    if (multi && vector.id() == LogicalTypeId::LIST) {
      return ListType::GetChildType(vector);
    }
    if (vector.id() != LogicalTypeId::ARRAY) {
      invalid();
    }
    const auto dim = ArrayType::GetSize(vector);
    if (size.IsValid() && size.GetIndex() != dim) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG(SQLIdentifier::ToString(function.GetName()),
                              ": Array arguments must be of the same size"));
    }
    size = dim;
    return ArrayType::GetChildType(vector);
  };
  const auto& left = element(takes_other(*arguments[0]) ? rhs : lhs);
  const auto& right = element(takes_other(*arguments[1]) ? lhs : rhs);
  if (!size.IsValid()) {
    invalid();
  }
  LogicalType common;
  if (!LogicalType::TryGetMaxLogicalType(input.GetClientContext(), left, right,
                                         common)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG(SQLIdentifier::ToString(function.GetName()),
              ": Cannot infer common element type (left = '", left.ToString(),
              "', right = '", right.ToString(), "')"));
  }
  if (common.id() != LogicalTypeId::FLOAT &&
      common.id() != LogicalTypeId::DOUBLE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG(SQLIdentifier::ToString(function.GetName()),
              ": Arguments must be ", shape, " of FLOAT or DOUBLE"));
  }
  auto target = LogicalType::ARRAY(common, size.GetIndex());
  types[0] = multi ? LogicalType::LIST(target) : std::move(target);
  types[1] = types[0];
  return common;
}

static std::unique_ptr<FunctionData> ArrayBinaryBind(
  BindScalarFunctionInput& input) {
  BindVectorPair(input, false);
  return nullptr;
}

template<typename TYPE, typename OP>
static void ArrayBinaryFold(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  const auto& func_name = BoundFunctionName(state);

  const auto count = args.size();
  auto& lhs_child = ArrayVector::GetChildMutable(args.data[0]);
  auto& rhs_child = ArrayVector::GetChildMutable(args.data[1]);

  const auto& lhs_child_validity = FlatVector::Validity(lhs_child);
  const auto& rhs_child_validity = FlatVector::Validity(rhs_child);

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

    if (!lhs_format.validity.RowIsValid(lhs_idx) ||
        !rhs_format.validity.RowIsValid(rhs_idx)) {
      FlatVector::SetNull(result, i, true);
      continue;
    }

    const auto left_offset = lhs_idx * array_size;
    if (!lhs_child_validity.CheckAllValid(left_offset + array_size,
                                          left_offset)) {
      ThrowNullElements(func_name, "left argument");
    }

    const auto right_offset = rhs_idx * array_size;
    if (!rhs_child_validity.CheckAllValid(right_offset + array_size,
                                          right_offset)) {
      ThrowNullElements(func_name, "right argument");
    }

    res_data[i] = OP::Operation(lhs_data + left_offset, rhs_data + right_offset,
                                array_size);
  }

  if (count == 1) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
}

static auto ArrayBinaryFoldStats(ClientContext& context,
                                 FunctionStatisticsInput& input)
  -> std::unique_ptr<BaseStatistics> {
  const auto& lhs_stats = input.child_stats[0];
  const auto& rhs_stats = input.child_stats[1];
  auto new_stats = NumericStats::CreateUnknown(input.expr.GetReturnType());
  new_stats.CombineValidity(lhs_stats, rhs_stats);
  if (!lhs_stats.CanHaveNoNull() || !rhs_stats.CanHaveNoNull()) {
    new_stats.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
  }

  auto& lhs_child_stats = ArrayStats::GetChildStats(lhs_stats);
  auto& rhs_child_stats = ArrayStats::GetChildStats(rhs_stats);

  if (lhs_child_stats.CanHaveNull() || rhs_child_stats.CanHaveNull()) {
    return new_stats.ToUnique();
  }

  input.expr.FunctionMutable().SetErrorMode(FunctionErrors::CANNOT_ERROR);

  return new_stats.ToUnique();
}

template<typename OP>
static ScalarFunctionSet BinaryFoldSet() {
  ScalarFunctionSet set;
  for (auto& type : LogicalType::Real()) {
    const auto is_float = type.id() == LogicalTypeId::FLOAT;

    const auto list = LogicalType::LIST(type);
    ScalarFunction list_fun(
      {}, type,
      is_float ? ListBinaryFold<float, OP> : ListBinaryFold<double, OP>);
    list_fun.SetFallible();
    list_fun.GetSignature()
      .AddParameter("list1", list)
      .AddParameter("list2", list);
    set.AddFunction(list_fun);

    const auto array = LogicalType::ARRAY(type, optional_idx());
    ScalarFunction array_fun(
      {}, type,
      is_float ? ArrayBinaryFold<float, OP> : ArrayBinaryFold<double, OP>,
      ArrayBinaryBind, ArrayBinaryFoldStats);
    array_fun.SetFallible();
    array_fun.GetSignature()
      .AddParameter("array1", array)
      .AddParameter("array2", array);
    set.AddFunction(array_fun);
  }
  return set;
}

template<typename TYPE, typename OP>
static void ListNorm(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& input = args.data[0];
  auto& child = ListVector::GetChildMutable(input);
  child.Flatten();
  CheckElementsRead(args, 0, BoundFunctionName(state), "argument");
  auto data = FlatVector::GetData<TYPE>(child);
  UnaryExecutor::Execute<list_entry_t, TYPE>(
    input, result, args.size(), [&](const list_entry_t& entry) {
      return OP::Operation(data + entry.offset, entry.length);
    });
}

template<typename TYPE, typename OP>
static void ArrayNorm(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& input = args.data[0];
  const auto count = args.size();
  auto& child = ArrayVector::GetChildMutable(input);
  const auto& child_validity = FlatVector::Validity(child);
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

template<typename TYPE, typename OP>
static void ListNormalize(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  auto& input = args.data[0];
  const auto count = args.size();
  auto& child = ListVector::GetChildMutable(input);
  child.Flatten();
  CheckElementsRead(args, 0, BoundFunctionName(state), "argument");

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
  auto res_data =
    FlatVector::GetDataMutable<TYPE>(ListVector::GetChildMutable(result));

  idx_t offset = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto idx = format.sel->get_index(i);
    if (!format.validity.RowIsValid(idx)) {
      FlatVector::SetNull(result, i, true);
      continue;
    }
    const auto& entry = entries[idx];
    res_entries[i] = list_entry_t(offset, entry.length);
    OP::Operation(data + entry.offset, res_data + offset, entry.length);
    offset += entry.length;
  }
  ListVector::SetListSize(result, offset);

  if (count == 1) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
}

template<typename TYPE, typename OP>
static void ArrayNormalize(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  auto& input = args.data[0];
  const auto count = args.size();
  auto& child = ArrayVector::GetChildMutable(input);
  const auto& child_validity = FlatVector::Validity(child);
  const auto array_size = ArrayType::GetSize(input.GetType());

  UnifiedVectorFormat format;
  input.ToUnifiedFormat(format);

  auto data = FlatVector::GetData<TYPE>(child);
  auto& res_child = ArrayVector::GetChildMutable(result);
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

static std::unique_ptr<FunctionData> ArrayNormBind(
  BindScalarFunctionInput& input) {
  auto& array = input.GetBoundFunction().GetArguments()[0];
  array = LogicalType::ARRAY(
    ArrayType::GetChildType(array),
    ArrayType::GetSize(input.GetArguments()[0]->GetReturnType()));
  return nullptr;
}

static std::unique_ptr<FunctionData> ArrayNormalizeBind(
  BindScalarFunctionInput& input) {
  ArrayNormBind(input);
  auto& bound_function = input.GetBoundFunction();
  bound_function.SetReturnType(bound_function.GetArguments()[0]);
  return nullptr;
}

template<typename OP>
static ScalarFunctionSet NormSet() {
  ScalarFunctionSet set;
  for (auto& type : LogicalType::Real()) {
    const auto is_float = type.id() == LogicalTypeId::FLOAT;

    ScalarFunction list_fun(
      {}, type, is_float ? ListNorm<float, OP> : ListNorm<double, OP>);
    list_fun.SetFallible();
    list_fun.GetSignature().AddParameter("list", LogicalType::LIST(type));
    set.AddFunction(list_fun);

    ScalarFunction array_fun(
      {}, type, is_float ? ArrayNorm<float, OP> : ArrayNorm<double, OP>,
      ArrayNormBind);
    array_fun.SetFallible();
    array_fun.GetSignature().AddParameter(
      "array", LogicalType::ARRAY(type, optional_idx()));
    set.AddFunction(array_fun);
  }
  return set;
}

template<typename OP>
static ScalarFunctionSet NormalizeSet() {
  ScalarFunctionSet set;
  for (auto& type : LogicalType::Real()) {
    const auto is_float = type.id() == LogicalTypeId::FLOAT;

    const auto list = LogicalType::LIST(type);
    ScalarFunction list_fun(
      {}, list,
      is_float ? ListNormalize<float, OP> : ListNormalize<double, OP>);
    list_fun.SetFallible();
    list_fun.GetSignature().AddParameter("list", list);
    set.AddFunction(list_fun);

    const auto array = LogicalType::ARRAY(type, optional_idx());
    ScalarFunction array_fun(
      {}, array,
      is_float ? ArrayNormalize<float, OP> : ArrayNormalize<double, OP>,
      ArrayNormalizeBind);
    array_fun.SetFallible();
    array_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
    array_fun.GetSignature().AddParameter("array", array);
    set.AddFunction(array_fun);
  }
  return set;
}

template<typename TYPE>
static void MaxSimAccumulateImpl(const TYPE* query, idx_t query_count,
                                 const TYPE* doc, idx_t doc_count, idx_t dim,
                                 TYPE* best) {
  for (idx_t j = 0; j < doc_count; j++) {
    const auto vector = doc + j * dim;
    for (idx_t i = 0; i < query_count; i++) {
      const auto score =
        InnerProductOp::Operation(query + i * dim, vector, dim);
      if (score > best[i]) {
        best[i] = score;
      }
    }
  }
}

template<typename TYPE>
static TYPE MaxSimSumImpl(const TYPE* best, idx_t count) {
  TYPE sum = 0;
  for (idx_t i = 0; i < count; i++) {
    sum += best[i];
  }
  return sum;
}

IRS_NO_INLINE void MaxSimAccumulate(const float* query, idx_t query_count,
                                    const float* doc, idx_t doc_count,
                                    idx_t dim, float* best) {
  MaxSimAccumulateImpl(query, query_count, doc, doc_count, dim, best);
}

IRS_NO_INLINE void MaxSimAccumulate(const double* query, idx_t query_count,
                                    const double* doc, idx_t doc_count,
                                    idx_t dim, double* best) {
  MaxSimAccumulateImpl(query, query_count, doc, doc_count, dim, best);
}

IRS_NO_INLINE float MaxSimSum(const float* best, idx_t count) {
  return MaxSimSumImpl(best, count);
}

IRS_NO_INLINE double MaxSimSum(const double* best, idx_t count) {
  return MaxSimSumImpl(best, count);
}

void ThrowMaxSimNullDocument() {
  ThrowNullElements(Identifier{"maxsim"}, "left argument");
}

template<typename TYPE>
static void ListOfArraysMaxSim(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  const auto& func_name = BoundFunctionName(state);

  auto& doc_vec = args.data[0];
  auto& query_vec = args.data[1];
  auto& doc_arrays = ListVector::GetChildMutable(doc_vec);
  auto& query_arrays = ListVector::GetChildMutable(query_vec);
  doc_arrays.Flatten();
  query_arrays.Flatten();

  const auto dim = ArrayType::GetSize(doc_arrays.GetType());
  D_ASSERT(dim == ArrayType::GetSize(query_arrays.GetType()));
  auto& doc_values = ArrayVector::GetChildMutable(doc_arrays);
  auto& query_values = ArrayVector::GetChildMutable(query_arrays);
  const auto& doc_array_validity = FlatVector::Validity(doc_arrays);
  const auto& query_array_validity = FlatVector::Validity(query_arrays);
  const auto& doc_value_validity = FlatVector::Validity(doc_values);
  const auto& query_value_validity = FlatVector::Validity(query_values);
  const auto doc_data = FlatVector::GetData<TYPE>(doc_values);
  const auto query_data = FlatVector::GetData<TYPE>(query_values);

  const auto all_valid = [dim](const ValidityMask& arrays,
                               const ValidityMask& values,
                               const list_entry_t& entry) {
    return arrays.CheckAllValid(entry.offset + entry.length, entry.offset) &&
           values.CheckAllValid((entry.offset + entry.length) * dim,
                                entry.offset * dim);
  };

  std::vector<TYPE> best;
  BinaryExecutor::Execute<list_entry_t, list_entry_t, TYPE>(
    doc_vec, query_vec, result,
    [&](const list_entry_t& doc,
        const list_entry_t& query) -> std::optional<TYPE> {
      if (doc.length == 0 || query.length == 0) {
        return std::nullopt;
      }
      if (!all_valid(doc_array_validity, doc_value_validity, doc)) {
        ThrowMaxSimNullDocument();
      }
      if (!all_valid(query_array_validity, query_value_validity, query)) {
        ThrowNullElements(func_name, "right argument");
      }
      best.assign(query.length, NumericLimits<TYPE>::Minimum());
      MaxSimAccumulate(query_data + query.offset * dim, query.length,
                       doc_data + doc.offset * dim, doc.length, dim,
                       best.data());
      return MaxSimSum(best.data(), query.length);
    });
}

static std::unique_ptr<FunctionData> MaxSimBind(
  BindScalarFunctionInput& input) {
  const auto common_type = BindVectorPair(input, true);
  if (common_type.IsUnknown()) {
    return nullptr;
  }
  auto& bound_function = input.GetBoundFunction();
  bound_function.SetReturnType(common_type);
  bound_function.SetFunctionCallback(common_type.id() == LogicalTypeId::FLOAT
                                       ? ListOfArraysMaxSim<float>
                                       : ListOfArraysMaxSim<double>);
  return nullptr;
}

ScalarFunctionSet MaxsimFun::GetFunctions() {
  const auto vectors = LogicalType::LIST(LogicalType::ANY);
  ScalarFunction fun({}, LogicalType::FLOAT, ListOfArraysMaxSim<float>,
                     MaxSimBind);
  fun.SetFallible();
  fun.GetSignature()
    .AddParameter("document", vectors)
    .AddParameter("query", vectors);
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

ScalarFunctionSet L1NormFun::GetFunctions() { return NormSet<L1NormOp>(); }

ScalarFunctionSet L2NormFun::GetFunctions() { return NormSet<L2NormOp>(); }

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

}  // namespace duckdb
