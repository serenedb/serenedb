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
#include <utility>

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
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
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

template<typename TYPE>
struct ArrayArgument {
  static ArrayArgument Of(Vector& vector, UnifiedVectorFormat& format) {
    auto& values = ArrayVector::GetChildMutable(vector);
    vector.ToUnifiedFormat(format);
    const auto& elements = FlatVector::Validity(values);
    return {
      .sel = *format.sel,
      .rows = format.validity,
      .elements = elements,
      .data = FlatVector::GetData<TYPE>(values),
      .has_null_rows = !format.validity.CannotHaveNull(),
      .has_null_elements = !elements.CannotHaveNull(),
    };
  }

  IRS_FORCE_INLINE bool Find(idx_t row, idx_t& index) const {
    index = sel.get_index(row);
    return !has_null_rows || rows.RowIsValid(index);
  }

  IRS_FORCE_INLINE const TYPE* Elements(idx_t index, idx_t size,
                                        const char* name,
                                        ExpressionState& state) const {
    const auto offset = index * size;
    if (has_null_elements && !elements.CheckAllValid(offset + size, offset)) {
      ThrowNullElements(BoundFunctionName(state), name);
    }
    return data + offset;
  }

  const SelectionVector& sel;
  const ValidityMask& rows;
  const ValidityMask& elements;
  const TYPE* data;
  bool has_null_rows;
  bool has_null_elements;
};

template<typename TYPE, typename F>
static void ForEachArray(DataChunk& args, ExpressionState& state,
                         Vector& result, const F f) {
  UnifiedVectorFormat format;
  const auto argument = ArrayArgument<TYPE>::Of(args.data[0], format);
  const auto count = args.size();
  const auto size = ArrayType::GetSize(args.data[0].GetType());
  for (idx_t row = 0; row < count; row++) {
    idx_t index;
    if (!argument.Find(row, index)) {
      FlatVector::SetNull(result, row, true);
      continue;
    }
    f(row, argument.Elements(index, size, "argument", state), size);
  }
  if (count == 1) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
}

template<typename TYPE, typename F>
static void ForEachArrayPair(DataChunk& args, ExpressionState& state,
                             Vector& result, const F f) {
  UnifiedVectorFormat left_format;
  UnifiedVectorFormat right_format;
  const auto left = ArrayArgument<TYPE>::Of(args.data[0], left_format);
  const auto right = ArrayArgument<TYPE>::Of(args.data[1], right_format);
  const auto count = args.size();
  const auto size = ArrayType::GetSize(args.data[0].GetType());
  D_ASSERT(size == ArrayType::GetSize(args.data[1].GetType()));
  for (idx_t row = 0; row < count; row++) {
    idx_t left_index;
    idx_t right_index;
    if (!left.Find(row, left_index) || !right.Find(row, right_index)) {
      FlatVector::SetNull(result, row, true);
      continue;
    }
    const auto lhs = left.Elements(left_index, size, "left argument", state);
    const auto rhs = right.Elements(right_index, size, "right argument", state);
    f(row, lhs, rhs, size);
  }
  if (count == 1) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
}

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
          ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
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
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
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
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(SQLIdentifier::ToString(function.GetName()),
              ": Cannot infer common element type (left = '", left.ToString(),
              "', right = '", right.ToString(), "')"));
  }
  if (common.id() != LogicalTypeId::FLOAT &&
      common.id() != LogicalTypeId::DOUBLE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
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
  const auto folded = FlatVector::GetDataMutable<TYPE>(result);
  ForEachArrayPair<TYPE>(
    args, state, result,
    [folded](idx_t row, const TYPE* left, const TYPE* right, idx_t size)
      IRS_FORCE_INLINE { folded[row] = OP::Operation(left, right, size); });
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

static ScalarFunction MakeVectorFunction(
  std::string_view name, size_t arguments, const LogicalType& vector,
  const LogicalType& result, scalar_function_t function,
  bind_scalar_function_t bind = nullptr,
  function_statistics_t statistics = nullptr) {
  ScalarFunction fun({}, result, std::move(function), bind, statistics);
  fun.SetFallible();
  for (size_t i = 1; i <= arguments; i++) {
    fun.GetSignature().AddParameter(
      Identifier{arguments == 1 ? std::string{name} : absl::StrCat(name, i)},
      vector);
  }
  return fun;
}

template<typename F>
static ScalarFunctionSet ForFloatAndDouble(F&& add) {
  ScalarFunctionSet set;
  add.template operator()<float>(set, LogicalType::FLOAT);
  add.template operator()<double>(set, LogicalType::DOUBLE);
  return set;
}

template<typename OP>
static ScalarFunctionSet BinaryFoldSet() {
  return ForFloatAndDouble(
    []<typename T>(ScalarFunctionSet& set, const LogicalType& type) {
      set.AddFunction(MakeVectorFunction("list", 2, LogicalType::LIST(type),
                                         type, ListBinaryFold<T, OP>));
      set.AddFunction(MakeVectorFunction(
        "array", 2, LogicalType::ARRAY(type, optional_idx()), type,
        ArrayBinaryFold<T, OP>, ArrayBinaryBind, ArrayBinaryFoldStats));
    });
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
  const auto norms = FlatVector::GetDataMutable<TYPE>(result);
  ForEachArray<TYPE>(
    args, state, result,
    [norms](idx_t row, const TYPE* values, idx_t size)
      IRS_FORCE_INLINE { norms[row] = OP::Operation(values, size); });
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
  const auto normalized =
    FlatVector::GetDataMutable<TYPE>(ArrayVector::GetChildMutable(result));
  ForEachArray<TYPE>(args, state, result,
                     [normalized](idx_t row, const TYPE* values, idx_t size)
                       IRS_FORCE_INLINE {
                         OP::Operation(values, normalized + row * size, size);
                       });
}

template<typename TYPE>
static void ArrayCrossProduct(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  const auto products =
    FlatVector::GetDataMutable<TYPE>(ArrayVector::GetChildMutable(result));
  ForEachArrayPair<TYPE>(
    args, state, result,
    [products](idx_t row, const TYPE* left, const TYPE* right, idx_t)
      IRS_FORCE_INLINE {
        const auto lx = left[0], ly = left[1], lz = left[2];
        const auto rx = right[0], ry = right[1], rz = right[2];
        const auto product = products + row * 3;
        product[0] = ly * rz - lz * ry;
        product[1] = lz * rx - lx * rz;
        product[2] = lx * ry - ly * rx;
      });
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
  return ForFloatAndDouble([]<typename T>(ScalarFunctionSet& set,
                                          const LogicalType& type) {
    set.AddFunction(MakeVectorFunction("list", 1, LogicalType::LIST(type), type,
                                       ListNorm<T, OP>));
    set.AddFunction(MakeVectorFunction("array", 1,
                                       LogicalType::ARRAY(type, optional_idx()),
                                       type, ArrayNorm<T, OP>, ArrayNormBind));
  });
}

template<typename OP>
static ScalarFunctionSet NormalizeSet() {
  return ForFloatAndDouble(
    []<typename T>(ScalarFunctionSet& set, const LogicalType& type) {
      const auto list = LogicalType::LIST(type);
      set.AddFunction(
        MakeVectorFunction("list", 1, list, list, ListNormalize<T, OP>));
      const auto array = LogicalType::ARRAY(type, optional_idx());
      auto normalize = MakeVectorFunction(
        "array", 1, array, array, ArrayNormalize<T, OP>, ArrayNormalizeBind);
      normalize.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
      set.AddFunction(std::move(normalize));
    });
}

ScalarFunctionSet ArrayCrossProductFun::GetFunctions() {
  return ForFloatAndDouble(
    []<typename T>(ScalarFunctionSet& set, const LogicalType& type) {
      const auto vector = LogicalType::ARRAY(type, 3);
      set.AddFunction(
        MakeVectorFunction("array", 2, vector, vector, ArrayCrossProduct<T>));
    });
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
