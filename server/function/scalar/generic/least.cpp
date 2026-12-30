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

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

struct LeastOp {
  using OP = LessThan;

  static OrderByNullType NullOrdering() { return OrderByNullType::NULLS_LAST; }
};

struct GreaterOp {
  using OP = GreaterThan;

  static OrderByNullType NullOrdering() { return OrderByNullType::NULLS_FIRST; }
};

template<typename OP>
struct LeastOperator {
  template<typename T>
  static T Operation(T left, T right) {
    return OP::Operation(left, right) ? left : right;
  }
};

template<typename OP>
struct DenseCompare {
  template<typename T>
  static inline bool Operation(T left, T right) {
    if constexpr (std::is_floating_point_v<T>) {
      if constexpr (std::is_same_v<OP, GreaterThan>) {
        return ((left > right) | (left != left)) & (right == right);
      } else {
        return ((left < right) | (right != right)) & (left == left);
      }
    } else {
      return OP::Operation(left, right);
    }
  }
};

template<typename OP>
struct DenseLeastGreatestOperator {
  template<typename T>
  static inline T Operation(T candidate, T current) {
    return DenseCompare<OP>::Operation(candidate, current) ? candidate
                                                           : current;
  }
};

template<typename T, typename OP, bool LEFT_CONSTANT, bool RIGHT_CONSTANT>
void DenseLeastGreatestPair(const T* IRS_RESTRICT left,
                            const T* IRS_RESTRICT right, T* IRS_RESTRICT result,
                            idx_t count) {
  for (idx_t i = 0; i < count; i++) {
    result[i] = DenseLeastGreatestOperator<OP>::Operation(
      right[RIGHT_CONSTANT ? 0 : i], left[LEFT_CONSTANT ? 0 : i]);
  }
}

template<typename T, typename OP, bool CONSTANT>
void DenseLeastGreatestFold(const T* IRS_RESTRICT input, T* IRS_RESTRICT result,
                            idx_t count) {
  for (idx_t i = 0; i < count; i++) {
    result[i] = DenseLeastGreatestOperator<OP>::Operation(
      input[CONSTANT ? 0 : i], result[i]);
  }
}

template<typename T>
const T* DenseInputData(const Vector& input) {
  return input.GetVectorType() == VectorType::CONSTANT_VECTOR
           ? ConstantVector::GetData<T>(input)
           : FlatVector::GetData<T>(input);
}

template<typename T, typename OP>
bool TryDenseLeastGreatest(DataChunk& args, Vector& result) {
  const auto count = args.size();
  bool has_flat = false;
  idx_t input_count = 0;
  for (auto& input : args.data) {
    if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (!ConstantVector::IsNull(input)) {
        input_count++;
      }
      continue;
    }
    if (input.GetVectorType() != VectorType::FLAT_VECTOR ||
        !FlatVector::Validity(input).CheckAllValid(count)) {
      return false;
    }
    has_flat = true;
    input_count++;
  }
  if (!has_flat || input_count < 2) {
    return false;
  }

  result.SetVectorType(VectorType::FLAT_VECTOR);
  if (result.size() != count) {
    FlatVector::SetSize(result, count);
  }
  FlatVector::ValidityMutable(result).Reset(count);
  auto result_data = FlatVector::GetDataMutable<T>(result);
  optional_ptr<const Vector> first;
  bool folded = false;
  for (auto& input : args.data) {
    const auto constant = input.GetVectorType() == VectorType::CONSTANT_VECTOR;
    if (constant && ConstantVector::IsNull(input)) {
      continue;
    }
    if (!first) {
      first = input;
      continue;
    }
    auto input_data = DenseInputData<T>(input);
    if (folded) {
      if (constant) {
        DenseLeastGreatestFold<T, OP, true>(input_data, result_data, count);
      } else {
        DenseLeastGreatestFold<T, OP, false>(input_data, result_data, count);
      }
      continue;
    }
    auto first_data = DenseInputData<T>(*first);
    const auto first_constant =
      first->GetVectorType() == VectorType::CONSTANT_VECTOR;
    if (first_constant && constant) {
      DenseLeastGreatestPair<T, OP, true, true>(first_data, input_data,
                                                result_data, count);
    } else if (first_constant) {
      DenseLeastGreatestPair<T, OP, true, false>(first_data, input_data,
                                                 result_data, count);
    } else if (constant) {
      DenseLeastGreatestPair<T, OP, false, true>(first_data, input_data,
                                                 result_data, count);
    } else {
      DenseLeastGreatestPair<T, OP, false, false>(first_data, input_data,
                                                  result_data, count);
    }
    folded = true;
  }
  return true;
}

struct LeastGreatestSortKeyState : public FunctionLocalState {
  explicit LeastGreatestSortKeyState(idx_t column_count,
                                     OrderByNullType null_ordering)
    : modifiers(OrderType::ASCENDING, null_ordering) {
    std::vector<LogicalType> types;
    // initialize sort key chunk
    for (idx_t i = 0; i < column_count; i++) {
      types.push_back(LogicalType::BLOB);
    }
    sort_keys.Initialize(Allocator::DefaultAllocator(), types);
    intermediate.Initialize(Allocator::DefaultAllocator(), {LogicalType::BLOB});
  }

  DataChunk sort_keys;
  DataChunk intermediate;
  OrderModifiers modifiers;
};

template<typename OP>
std::unique_ptr<FunctionLocalState> LeastGreatestSortKeyInit(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  return std::make_unique<LeastGreatestSortKeyState>(expr.GetChildren().size(),
                                                     OP::NullOrdering());
}

struct LeastGreatestCollatedBindData : public FunctionData {
  explicit LeastGreatestCollatedBindData(std::unique_ptr<Expression> key_p)
    : key(std::move(key_p)) {}

  std::unique_ptr<Expression> key;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<LeastGreatestCollatedBindData>(key->Copy());
  }

  bool Equals(const FunctionData& other_p) const override {
    return key->Equals(*downCast<LeastGreatestCollatedBindData>(other_p).key);
  }
};

struct LeastGreatestCollatedState : public FunctionLocalState {
  LeastGreatestCollatedState(ExpressionState& state, const Expression& key,
                             const LogicalType& value_type, idx_t column_count)
    : executor(state, key),
      encode_keys(key.GetReturnType().id() != LogicalTypeId::BLOB),
      column_offsets(column_count) {
    input.InitializeEmpty({value_type});
    keys.Initialize(state.GetAllocator(), std::vector<LogicalType>(
                                            column_count, key.GetReturnType()));
    if (encode_keys) {
      sort_keys.Initialize(
        state.GetAllocator(),
        std::vector<LogicalType>(column_count, LogicalType::BLOB));
    }
  }

  ExpressionExecutor executor;
  OrderModifiers modifiers;
  const bool encode_keys;
  DataChunk input;
  DataChunk keys;
  DataChunk sort_keys;
  std::vector<idx_t> column_offsets;
  SelectionVector gather_sel{STANDARD_VECTOR_SIZE};
  bool has_key[STANDARD_VECTOR_SIZE];
  string_t best_keys[STANDARD_VECTOR_SIZE];
  idx_t winners[STANDARD_VECTOR_SIZE];
};

std::unique_ptr<FunctionLocalState> LeastGreatestCollatedInit(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  auto& key = *downCast<LeastGreatestCollatedBindData>(*bind_data).key;
  return std::make_unique<LeastGreatestCollatedState>(
    state, key, expr.GetReturnType(), expr.GetChildren().size());
}

template<bool STRING>
struct StandardLeastGreatest {
  static constexpr bool IS_STRING = STRING;

  static DataChunk& Prepare(DataChunk& args, ExpressionState&) { return args; }

  static Vector& TargetVector(Vector& result, ExpressionState&) {
    return result;
  }

  static void FinalizeResult(idx_t rows, bool result_has_value[],
                             Vector& result, ExpressionState&) {
    auto& result_mask = FlatVector::ValidityMutable(result);
    for (idx_t i = 0; i < rows; i++) {
      if (!result_has_value[i]) {
        result_mask.SetInvalid(i);
      }
    }
  }
};

struct SortKeyLeastGreatest {
  static constexpr bool IS_STRING = false;

  static DataChunk& Prepare(DataChunk& args, ExpressionState& state) {
    auto& lstate = downCast<LeastGreatestSortKeyState>(
      *ExecuteFunctionState::GetFunctionState(state));
    lstate.sort_keys.Reset();
    lstate.intermediate.Reset();
    for (idx_t c_idx = 0; c_idx < args.ColumnCount(); c_idx++) {
      CreateSortKeyHelpers::CreateExactSortKey(args.data[c_idx], args.size(),
                                               lstate.modifiers,
                                               lstate.sort_keys.data[c_idx]);
    }
    return lstate.sort_keys;
  }

  static Vector& TargetVector(Vector& result, ExpressionState& state) {
    auto& lstate = downCast<LeastGreatestSortKeyState>(
      *ExecuteFunctionState::GetFunctionState(state));
    return lstate.intermediate.data[0];
  }

  static void FinalizeResult(idx_t rows, bool result_has_value[],
                             Vector& result, ExpressionState& state) {
    auto& lstate = downCast<LeastGreatestSortKeyState>(
      *ExecuteFunctionState::GetFunctionState(state));
    auto result_keys =
      FlatVector::GetData<string_t>(lstate.intermediate.data[0]);
    auto& result_mask = FlatVector::ValidityMutable(result);
    for (idx_t i = 0; i < rows; i++) {
      if (!result_has_value[i]) {
        result_mask.SetInvalid(i);
      } else {
        CreateSortKeyHelpers::DecodeSortKey(result_keys[i], result, i,
                                            lstate.modifiers);
      }
    }
  }
};

template<typename OP>
void PickCollatedWinners(DataChunk& args, LeastGreatestCollatedState& lstate) {
  const auto rows = args.size();
  memset(lstate.has_key, 0, rows * sizeof(bool));
  memset(lstate.winners, 0, rows * sizeof(idx_t));
  lstate.input.SetCardinalityUnsafe(rows);
  lstate.keys.Reset();
  lstate.sort_keys.Reset();
  for (idx_t col_idx = 0; col_idx < args.ColumnCount(); col_idx++) {
    auto& arg = args.data[col_idx];
    if (arg.GetVectorType() == VectorType::CONSTANT_VECTOR &&
        ConstantVector::IsNull(arg)) {
      continue;
    }
    lstate.input.data[0].Reference(arg);
    auto& key = lstate.keys.data[col_idx];
    lstate.executor.ExecuteExpression(lstate.input, key);
    auto& comparable =
      lstate.encode_keys ? lstate.sort_keys.data[col_idx] : key;
    if (lstate.encode_keys) {
      CreateSortKeyHelpers::CreateSortKey(key, rows, lstate.modifiers,
                                          comparable);
    }
    auto validity = arg.Validity();
    auto values = comparable.Values<string_t>();
    for (idx_t i = 0; i < rows; i++) {
      if (!validity.IsValid(i)) {
        continue;
      }
      const auto value = values[i].GetValue();
      if (!lstate.has_key[i] ||
          OP::template Operation<string_t>(value, lstate.best_keys[i])) {
        lstate.has_key[i] = true;
        lstate.best_keys[i] = value;
        lstate.winners[i] = col_idx;
      }
    }
  }
}

void GatherCollatedWinners(DataChunk& args, LeastGreatestCollatedState& lstate,
                           Vector& result) {
  const auto rows = args.size();
  auto& offsets = lstate.column_offsets;
  memset(offsets.data(), 0, offsets.size() * sizeof(idx_t));
  for (idx_t i = 0; i < rows; i++) {
    offsets[lstate.winners[i]]++;
  }
  idx_t start = 0;
  for (idx_t col_idx = 0; col_idx < offsets.size(); col_idx++) {
    const auto wins = offsets[col_idx];
    if (wins == rows) {
      result.Reference(args.data[col_idx]);
      return;
    }
    offsets[col_idx] = start;
    start += wins;
  }

  SelectionVector result_sel(rows);
  for (idx_t i = 0; i < rows; i++) {
    const auto position = offsets[lstate.winners[i]]++;
    lstate.gather_sel.set_index(position, i);
    result_sel.set_index(i, position);
  }
  Vector gathered(result.GetType(), rows);
  idx_t begin = 0;
  for (idx_t col_idx = 0; col_idx < offsets.size(); col_idx++) {
    const auto end = offsets[col_idx];
    if (end != begin) {
      VectorOperations::Copy(args.data[col_idx], gathered, lstate.gather_sel,
                             end, begin, begin);
      begin = end;
    }
  }
  result.Slice(gathered, result_sel, rows);
}

template<typename OP>
void CollatedLeastGreatestFunction(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  auto& lstate = downCast<LeastGreatestCollatedState>(
    *ExecuteFunctionState::GetFunctionState(state));
  PickCollatedWinners<OP>(args, lstate);
  GatherCollatedWinners(args, lstate, result);
}

template<typename T, typename OP,
         typename BASE_OP = StandardLeastGreatest<false>>
void LeastGreatestFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  if (args.ColumnCount() == 1) {
    // single input: nop
    result.Reference(args.data[0]);
    return;
  }
  if constexpr (std::is_same_v<BASE_OP, StandardLeastGreatest<false>>) {
    if (TryDenseLeastGreatest<T, OP>(args, result)) {
      return;
    }
  }
  auto& input = BASE_OP::Prepare(args, state);
  auto& result_vector = BASE_OP::TargetVector(result, state);

  auto result_type = VectorType::CONSTANT_VECTOR;
  for (idx_t col_idx = 0; col_idx < input.ColumnCount(); col_idx++) {
    if (args.data[col_idx].GetVectorType() != VectorType::CONSTANT_VECTOR) {
      // non-constant input: result is not a constant vector
      result_type = VectorType::FLAT_VECTOR;
    }
    if (BASE_OP::IS_STRING) {
      // for string vectors we add a reference to the heap of the children
      StringVector::AddHeapReference(result_vector, input.data[col_idx]);
    }
  }

  auto result_data = FlatVector::ScatterWriter<T>(result_vector);
  bool result_has_value[STANDARD_VECTOR_SIZE]{false};
  // perform the operation column-by-column
  for (idx_t col_idx = 0; col_idx < input.ColumnCount(); col_idx++) {
    if (input.data[col_idx].GetVectorType() == VectorType::CONSTANT_VECTOR &&
        ConstantVector::IsNull(input.data[col_idx])) {
      // ignore null vector
      continue;
    }

    auto entries = input.data[col_idx].template Values<T>();

    if (entries.CanHaveNull()) {
      // potential new null entries: have to check the null mask
      for (idx_t i = 0; i < input.size(); i++) {
        auto entry = entries[i];
        if (entry.IsValid()) {
          // not a null entry: perform the operation and add to new set
          auto ivalue = entry.GetValue();
          if (!result_has_value[i] ||
              OP::template Operation<T>(ivalue, result_data[i])) {
            result_has_value[i] = true;
            result_data[i] = ivalue;
          }
        }
      }
    } else {
      // no new null entries: only need to perform the operation
      for (idx_t i = 0; i < input.size(); i++) {
        auto ivalue = entries.GetValueUnsafe(i);
        if (!result_has_value[i] ||
            OP::template Operation<T>(ivalue, result_data[i])) {
          result_has_value[i] = true;
          result_data[i] = ivalue;
        }
      }
    }
  }
  BASE_OP::FinalizeResult(input.size(), result_has_value, result, state);
  result.SetVectorType(result_type);
}

template<typename LEAST_GREATER_OP, typename T>
std::unique_ptr<BaseStatistics> PropagateLeastGreatestStats(
  std::span<const BaseStatistics> child_stats, const LogicalType& return_type) {
  constexpr bool IS_LEAST = std::is_same_v<LEAST_GREATER_OP, LeastOp>;

  struct Bound {
    T value;
    bool set = false;

    void Merge(T candidate, bool keep_smaller) {
      if (!set || (keep_smaller ? LessThan::Operation(candidate, value)
                                : GreaterThan::Operation(candidate, value))) {
        value = candidate;
        set = true;
      }
    }
  };

  // least/greatest always returns one of its inputs, so the result range is
  // built from the inputs' min/max values. A NULL input is skipped at runtime,
  // so only inputs that can never be NULL may tighten the "anchored" side of
  // the range:
  //
  //             | loose side (over all inputs) | anchored side (over non-null
  //             inputs)
  //   least     | min of the mins  -> min      | min of the maxes -> max
  //   greatest  | max of the maxes -> max      | max of the mins  -> min
  //
  // If every input can be NULL, a single input may end up deciding the result,
  // so the anchored side falls back to the opposite aggregation over all inputs
  Bound loose;
  Bound anchored;           // over non-null inputs only
  Bound anchored_fallback;  // over all inputs; used only when every input is
                            // nullable
  bool has_nonnull_input = false;
  for (auto& cs : child_stats) {
    const auto cmin = NumericStats::GetMinUnsafe<T>(cs);
    const auto cmax = NumericStats::GetMaxUnsafe<T>(cs);
    const auto loose_val = IS_LEAST ? cmin : cmax;
    const auto anchored_val = IS_LEAST ? cmax : cmin;

    loose.Merge(loose_val, /*keep_smaller=*/IS_LEAST);
    anchored_fallback.Merge(anchored_val, /*keep_smaller=*/!IS_LEAST);
    if (!cs.CanHaveNull()) {
      has_nonnull_input = true;
      anchored.Merge(anchored_val, /*keep_smaller=*/IS_LEAST);
    }
  }
  if (!has_nonnull_input) {
    anchored = anchored_fallback;
  }

  auto result = NumericStats::CreateEmpty(return_type);
  if constexpr (IS_LEAST) {
    NumericStats::SetMin(result, loose.value);
    NumericStats::SetMax(result, anchored.value);
  } else {
    NumericStats::SetMin(result, anchored.value);
    NumericStats::SetMax(result, loose.value);
  }
  result.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
  if (!has_nonnull_input) {
    // the result is NULL only if all inputs are NULL
    result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }
  return result.ToUnique();
}

template<typename LEAST_GREATER_OP>
std::unique_ptr<BaseStatistics> PropagateLeastGreatestStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& return_type = input.expr.GetReturnType();
  if (BaseStatistics::GetStatsType(return_type) !=
      StatisticsType::NUMERIC_STATS) {
    return nullptr;
  }
  for (auto& cs : child_stats) {
    if (cs.GetStatsType() != StatisticsType::NUMERIC_STATS ||
        !NumericStats::HasMinMax(cs)) {
      return nullptr;
    }
  }
  return VisitPhysicalType(return_type.InternalType(), [&]<typename T>() {
    return PropagateLeastGreatestStats<LEAST_GREATER_OP, T>(child_stats,
                                                            return_type);
  });
}

template<typename LEAST_GREATER_OP>
std::unique_ptr<FunctionData> TryBindCollatedLeastGreatest(
  ClientContext& context, BoundScalarFunction& bound_function,
  idx_t argument_count, const LogicalType& child_type) {
  if (argument_count < 2) {
    return nullptr;
  }
  std::unique_ptr<Expression> key =
    std::make_unique<BoundReferenceExpression>(child_type, storage_t(0));
  if (!ExpressionBinder::PushCollation(context, key, child_type)) {
    return nullptr;
  }
  bound_function.SetFunctionCallback(
    CollatedLeastGreatestFunction<typename LEAST_GREATER_OP::OP>);
  bound_function.SetInitStateCallback(LeastGreatestCollatedInit);
  return std::make_unique<LeastGreatestCollatedBindData>(std::move(key));
}

template<typename LEAST_GREATER_OP>
std::unique_ptr<FunctionData> BindLeastGreatest(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  LogicalType child_type =
    ExpressionBinder::GetExpressionReturnType(*arguments[0]);
  for (idx_t i = 1; i < arguments.size(); i++) {
    auto arg_type = ExpressionBinder::GetExpressionReturnType(*arguments[i]);
    if (!LogicalType::TryGetMaxLogicalType(context, child_type, arg_type,
                                           child_type)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("Cannot combine types of ", child_type.ToString(), " and ",
                arg_type.ToString(), " - an explicit cast is required"),
        CURSOR_POS(arguments[i]->GetQueryLocation()));
    }
  }
  switch (child_type.id()) {
    case LogicalTypeId::UNKNOWN:
      throw irs::ParameterNotResolved{};
    case LogicalTypeId::INTEGER_LITERAL:
      child_type = IntegerLiteral::GetType(child_type);
      break;
    case LogicalTypeId::STRING_LITERAL:
      child_type = LogicalType::VARCHAR;
      break;
    default:
      break;
  }
  for (auto& arg : bound_function.GetArguments()) {
    arg = child_type;
  }
  bound_function.SetReturnType(child_type);
  auto collated = TryBindCollatedLeastGreatest<LEAST_GREATER_OP>(
    context, bound_function, arguments.size(), child_type);
  if (collated) {
    return collated;
  }
  using OP = typename LEAST_GREATER_OP::OP;
  auto physical_type = child_type.id() == LogicalTypeId::TIME_TZ
                         ? PhysicalType::INVALID
                         : child_type.InternalType();
  switch (physical_type) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
      bound_function.SetFunctionCallback(LeastGreatestFunction<int8_t, OP>);
      break;
    case PhysicalType::INT16:
      bound_function.SetFunctionCallback(LeastGreatestFunction<int16_t, OP>);
      break;
    case PhysicalType::INT32:
      bound_function.SetFunctionCallback(LeastGreatestFunction<int32_t, OP>);
      break;
    case PhysicalType::INT64:
      bound_function.SetFunctionCallback(LeastGreatestFunction<int64_t, OP>);
      break;
    case PhysicalType::INT128:
      bound_function.SetFunctionCallback(LeastGreatestFunction<hugeint_t, OP>);
      break;
    case PhysicalType::UINT8:
      bound_function.SetFunctionCallback(LeastGreatestFunction<uint8_t, OP>);
      break;
    case PhysicalType::UINT16:
      bound_function.SetFunctionCallback(LeastGreatestFunction<uint16_t, OP>);
      break;
    case PhysicalType::UINT32:
      bound_function.SetFunctionCallback(LeastGreatestFunction<uint32_t, OP>);
      break;
    case PhysicalType::UINT64:
      bound_function.SetFunctionCallback(LeastGreatestFunction<uint64_t, OP>);
      break;
    case PhysicalType::UINT128:
      bound_function.SetFunctionCallback(LeastGreatestFunction<uhugeint_t, OP>);
      break;
    case PhysicalType::FLOAT:
      bound_function.SetFunctionCallback(LeastGreatestFunction<float, OP>);
      break;
    case PhysicalType::DOUBLE:
      bound_function.SetFunctionCallback(LeastGreatestFunction<double, OP>);
      break;
    case PhysicalType::VARCHAR:
      bound_function.SetFunctionCallback(
        LeastGreatestFunction<string_t, OP, StandardLeastGreatest<true>>);
      break;
    default:
      // fallback with sort keys
      bound_function.SetFunctionCallback(
        LeastGreatestFunction<string_t, OP, SortKeyLeastGreatest>);
      bound_function.SetInitStateCallback(
        LeastGreatestSortKeyInit<LEAST_GREATER_OP>);
      break;
  }
  return nullptr;
}

template<typename OP>
ScalarFunction GetLeastGreatestFunction() {
  ScalarFunction fun({{"arg1", LogicalType::ANY}}, LogicalType::ANY, nullptr,
                     BindLeastGreatest<OP>, PropagateLeastGreatestStats<OP>,
                     nullptr, LogicalType::ANY, FunctionStability::CONSISTENT,
                     FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

template<typename OP>
ScalarFunctionSet GetLeastGreatestFunctions() {
  ScalarFunctionSet fun_set;
  fun_set.AddFunction(GetLeastGreatestFunction<OP>());
  return fun_set;
}

}  // namespace

ScalarFunctionSet LeastFun::GetFunctions() {
  return GetLeastGreatestFunctions<LeastOp>();
}

ScalarFunctionSet GreatestFun::GetFunctions() {
  return GetLeastGreatestFunctions<GreaterOp>();
}

}  // namespace duckdb
