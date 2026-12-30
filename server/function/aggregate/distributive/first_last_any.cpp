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

#include <bit>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/optimizer/aggregate_rewrite.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {
namespace {

LogicalType DirectKeyType(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
      return LogicalType::INTEGER;
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::BIGINT:
      return LogicalType::BIGINT;
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
      return LogicalType::DOUBLE;
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      return type;
    default:
      return LogicalType::INVALID;
  }
}

template<bool LAST, bool SKIP_NULLS>
std::unique_ptr<Expression> RewriteOrderedFirst(AggregateRewriteInput& input) {
  if (!input.aggregate.GetOrderBys()) {
    return nullptr;
  }
  const auto& value = *input.aggregate.GetChildren()[0];
  if (value.IsVolatile() &&
      absl::c_any_of(input.aggregate.GetOrderBys()->orders,
                     [&](const BoundOrderByNode& order) {
                       return order.expression->Equals(value);
                     })) {
    return nullptr;
  }
  auto aggregate = downCast<BoundAggregateExpression>(input.aggregate.Copy());

  FunctionBinder binder(input.context);
  auto children = std::move(aggregate->GetChildrenMutable());
  std::string_view function_name;
  auto& orders = aggregate->GetOrderBysMutable()->orders;
  const bool nulls_lose =
    (orders[0].null_order == OrderByNullType::NULLS_LAST) != LAST;
  const auto key_type = DirectKeyType(orders[0].expression->GetReturnType());
  if (!SKIP_NULLS && orders.size() == 1 && nulls_lose &&
      key_type != LogicalType::INVALID) {
    const bool smallest = (orders[0].type == OrderType::ASCENDING) != LAST;
    function_name = smallest ? "arg_min_nulls_last" : "arg_max_nulls_last";
    children.push_back(BoundCastExpression::AddCastToType(
      input.context, std::move(orders[0].expression), key_type));
  } else {
    std::vector<std::unique_ptr<Expression>> sort_children;
    for (auto& order : orders) {
      sort_children.emplace_back(std::move(order.expression));
      sort_children.emplace_back(std::make_unique<BoundConstantExpression>(
        Value(order.GetOrderModifier())));
    }
    children.push_back(
      binder.BindScalarFunction("create_sort_key", std::move(sort_children)));
    function_name = LAST         ? "arg_max_null"
                    : SKIP_NULLS ? "arg_min"
                                 : "arg_min_null";
  }
  aggregate->GetOrderBysMutable().reset();
  return BindBuiltinAggregate(input.context, function_name, std::move(children),
                              std::move(aggregate->GetFilterMutable()),
                              aggregate->GetAggregateType());
}

//! The aggregate state of first/last/any_value is nullable on two levels: the
//! state itself is NULL when no row has been seen yet (is_set, the outer
//! optional), and the recorded value can itself be NULL (value_is_valid, the
//! inner optional). Valid exported states are e.g. NULL, {'value': NULL} and
//! {'value': 42}.
template<typename T>
struct FirstState {
  static constexpr const char* STATE_NAMES[] = {"value"};
  //! The value is exported with the aggregate's return type (e.g. DATE or UUID
  //! instead of the physical type)
  using STATE_TYPE = OptionalStateType<
    StructStateType<OptionalStateType<StateTypedValue<T, StateReturnType>>>>;

  using VALUE_TYPE = T;
  T value;
  //! Whether the recorded value is valid (i.e. not NULL)
  bool value_is_valid;
  //! Whether the state has been set (i.e. we have seen a row)
  bool is_set;
};

//! String state variant: strings are stored in the arena allocator, re-using
//! the previous allocation when overwriting the value (relevant for last, which
//! overwrites the value for every row).
struct FirstStringStateBase {
  string_t value;
  //! Whether the recorded value is valid (i.e. not NULL)
  bool value_is_valid;
  //! Whether the state has been set (i.e. we have seen a row)
  bool is_set;
  //! The size of the arena allocation for a non-inlined string value - not part
  //! of the exported state. Must be wide enough for
  //! std::bit_ceil(MAX_STRING_SIZE), which does not fit in a uint32_t.
  idx_t alloc_size;

  void Assign(string_t input, AggregateInputData& input_data) {
    if (input.IsInlined() || input_data.borrow_strings) {
      value = input;
      alloc_size = 0;
    } else {
      auto len = input.GetSize();
      char* ptr;
      if (alloc_size >= len) {
        ptr = value.GetDataWriteable();
      } else {
        alloc_size = std::bit_ceil(len);
        ptr = char_ptr_cast(input_data.allocator.Allocate(alloc_size));
      }
      memcpy(ptr, input.GetData(), len);
      value = string_t(ptr, UnsafeNumericCast<uint32_t>(len));
    }
  }
};

struct FirstStringState : FirstStringStateBase {
  static constexpr const char* STATE_NAMES[] = {"value"};
  //! The value is exported with the aggregate's return type - it can be e.g. a
  //! VARCHAR, BLOB or BIT value
  using STATE_TYPE = OptionalStateType<
    StructStateType<OptionalStateType<StateString<StateReturnType>>>>;
};

//! State for arbitrary types - the value is stored as a binary sort key,
//! exported as the aggregate's return type.
struct FirstSortKeyState : FirstStringStateBase {
  static constexpr const char* STATE_NAMES[] = {"value"};
  using STATE_TYPE = OptionalStateType<StructStateType<
    OptionalStateType<StateSortKey<StateReturnType, OrderType::ASCENDING>>>>;
};

struct FirstFunctionBase {
  static constexpr bool PLAIN_STATE = true;

  static bool IgnoreNull() { return false; }
};

template<bool LAST, typename FUNC>
static inline void ScanClusterRange(idx_t pos, idx_t end, FUNC&& func) {
  if constexpr (LAST) {
    for (idx_t k = end; k > pos; k--) {
      if (func(k - 1)) {
        return;
      }
    }
  } else {
    for (idx_t k = pos; k < end; k++) {
      if (func(k)) {
        return;
      }
    }
  }
}

template<bool LAST, bool SKIP_NULLS>
struct FirstFunction : public FirstFunctionBase {
  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    if (LAST || !state.is_set) {
      if (!unary_input.RowIsValid()) {
        if (!SKIP_NULLS) {
          state.is_set = true;
          state.value_is_valid = false;
        }
      } else {
        state.is_set = true;
        state.value_is_valid = true;
        state.value = input;
      }
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
  }

  // Clustered early-exit: first/any_value scan forward and stop at the first
  // valid value; last scans backward and stops at the first valid value from
  // the end.
  template<typename INPUT_TYPE, typename STATE_TYPE, typename OP,
           bool ALL_VALID>
  static void ClusteredOpInternal(STATE_TYPE& state, const INPUT_TYPE* vals,
                                  const sel_t* sel, const SelectionVector& isel,
                                  const ValidityMask& validity, idx_t pos,
                                  idx_t end) {
    if (!LAST && state.is_set) {
      return;
    }
    ScanClusterRange<LAST>(pos, end, [&](idx_t k) {
      auto idx = isel.get_index(sel ? sel[k] : k);
      if (ALL_VALID || validity.RowIsValidUnsafe(idx)) {
        state.is_set = true;
        state.value_is_valid = true;
        state.value = vals[idx];
        return true;
      }
      if (!SKIP_NULLS) {
        state.is_set = true;
        state.value_is_valid = false;
        return true;
      }
      return false;
    });
  }

  template<typename INPUT_TYPE, typename STATE_TYPE, typename OP>
  static void ClusteredOp(STATE_TYPE& state, const INPUT_TYPE* vals,
                          AggregateUnaryInput& input, const sel_t* sel,
                          const SelectionVector& isel,
                          const ValidityMask& validity, idx_t pos, idx_t end) {
    if (validity.CanHaveNull()) {
      ClusteredOpInternal<INPUT_TYPE, STATE_TYPE, OP, false>(
        state, vals, sel, isel, validity, pos, end);
    } else {
      ClusteredOpInternal<INPUT_TYPE, STATE_TYPE, OP, true>(
        state, vals, sel, isel, validity, pos, end);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    if (source.is_set && (LAST || !target.is_set)) {
      target = source;
    }
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set || !state.value_is_valid) {
      finalize_data.ReturnNull();
    } else {
      target = state.value;
    }
  }
};

template<bool LAST, bool SKIP_NULLS>
struct FirstFunctionStringBase : public FirstFunctionBase {
  template<typename STATE>
  static void SetValue(STATE& state, AggregateInputData& input_data,
                       string_t value, bool is_null) {
    if (is_null) {
      if (!SKIP_NULLS) {
        state.is_set = true;
        state.value_is_valid = false;
      }
    } else {
      state.is_set = true;
      state.value_is_valid = true;
      state.Assign(value, input_data);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input_data) {
    if (source.is_set && (LAST || !target.is_set)) {
      SetValue<STATE>(target, input_data, source.value, !source.value_is_valid);
    }
  }
};

template<bool LAST, bool SKIP_NULLS>
struct FirstFunctionString : FirstFunctionStringBase<LAST, SKIP_NULLS> {
  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    if (LAST || !state.is_set) {
      FirstFunctionStringBase<LAST, SKIP_NULLS>::template SetValue<STATE>(
        state, unary_input.input, input, !unary_input.RowIsValid());
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
  }

  template<typename INPUT_TYPE, typename STATE_TYPE, typename OP,
           bool ALL_VALID>
  static void ClusteredOpInternal(STATE_TYPE& state, const INPUT_TYPE* vals,
                                  AggregateUnaryInput& input, const sel_t* sel,
                                  const SelectionVector& isel,
                                  const ValidityMask& validity, idx_t pos,
                                  idx_t end) {
    if (!LAST && state.is_set) {
      return;
    }
    ScanClusterRange<LAST>(pos, end, [&](idx_t k) {
      auto idx = isel.get_index(sel ? sel[k] : k);
      bool is_null = ALL_VALID ? false : !validity.RowIsValidUnsafe(idx);
      FirstFunctionStringBase<LAST, SKIP_NULLS>::template SetValue<STATE_TYPE>(
        state, input.input, vals[idx], is_null);
      return state.is_set;
    });
  }

  template<typename INPUT_TYPE, typename STATE_TYPE, typename OP>
  static void ClusteredOp(STATE_TYPE& state, const INPUT_TYPE* vals,
                          AggregateUnaryInput& input, const sel_t* sel,
                          const SelectionVector& isel,
                          const ValidityMask& validity, idx_t pos, idx_t end) {
    if (validity.CanHaveNull()) {
      ClusteredOpInternal<INPUT_TYPE, STATE_TYPE, OP, false>(
        state, vals, input, sel, isel, validity, pos, end);
    } else {
      ClusteredOpInternal<INPUT_TYPE, STATE_TYPE, OP, true>(
        state, vals, input, sel, isel, validity, pos, end);
    }
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set || !state.value_is_valid) {
      finalize_data.ReturnNull();
    } else {
      target = StringVector::CopyBlob(finalize_data.result, state.value);
    }
  }
};

template<bool LAST, bool SKIP_NULLS>
struct FirstVectorFunction : FirstFunctionStringBase<LAST, SKIP_NULLS> {
  using STATE = FirstSortKeyState;

  static void Update(Vector inputs[], AggregateInputData& input_data, idx_t,
                     Vector& state_vector, idx_t count) {
    auto& input = inputs[0];
    UnifiedVectorFormat idata;
    input.ToUnifiedFormat(idata);

    UnifiedVectorFormat sdata;
    state_vector.ToUnifiedFormat(sdata);

    sel_t assign_sel[STANDARD_VECTOR_SIZE];
    idx_t assign_count = 0;

    auto states = UnifiedVectorFormat::GetData<STATE*>(sdata);
    for (idx_t i = 0; i < count; i++) {
      const auto idx = idata.sel->get_index(i);
      bool is_null = !idata.validity.RowIsValid(idx);
      if (SKIP_NULLS && is_null) {
        continue;
      }
      auto& state = *states[sdata.sel->get_index(i)];
      if (!LAST && state.is_set) {
        continue;
      }
      assign_sel[assign_count++] = NumericCast<sel_t>(i);
    }
    if (assign_count == 0) {
      // fast path - nothing to set
      return;
    }

    Vector sort_key(LogicalType::BLOB);
    OrderModifiers modifiers;
    // slice with a selection vector and generate sort keys
    if (assign_count == count) {
      CreateSortKeyHelpers::CreateExactSortKey(input, input.size(), modifiers,
                                               sort_key);
    } else {
      SelectionVector sel(assign_sel, STANDARD_VECTOR_SIZE);
      Vector sliced_input(input, sel, assign_count);
      CreateSortKeyHelpers::CreateExactSortKey(
        sliced_input, sliced_input.size(), modifiers, sort_key);
    }
    auto sort_key_data = FlatVector::GetData<string_t>(sort_key);

    // now assign sort keys
    for (idx_t i = 0; i < assign_count; i++) {
      const auto state_idx = sdata.sel->get_index(assign_sel[i]);
      auto& state = *states[state_idx];
      if (!LAST && state.is_set) {
        continue;
      }

      const auto idx = idata.sel->get_index(assign_sel[i]);
      bool is_null = !idata.validity.RowIsValid(idx);
      FirstFunctionStringBase<LAST, SKIP_NULLS>::template SetValue<STATE>(
        state, input_data, sort_key_data[i], is_null);
    }
  }

  template<typename STATE>
  static void Finalize(STATE& state, AggregateFinalizeData& finalize_data) {
    if (!state.is_set || !state.value_is_valid) {
      finalize_data.ReturnNull();
    } else {
      CreateSortKeyHelpers::DecodeSortKey(state.value, finalize_data.result,
                                          finalize_data.result_idx,
                                          OrderModifiers());
    }
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();

    function.GetArguments()[0] = arguments[0]->GetReturnType();
    function.SetReturnType(arguments[0]->GetReturnType());
    return nullptr;
  }
};

template<typename T, bool LAST, bool SKIP_NULLS>
void FirstFunctionClusterUpdate(Vector inputs[],
                                AggregateInputData& aggregate_input_data,
                                idx_t input_count,
                                const ClusteredAggr& clustered, idx_t count) {
  D_ASSERT(input_count == 1);
  UnifiedVectorFormat idata;
  inputs[0].ToUnifiedFormat(idata);
  auto input_data = UnifiedVectorFormat::GetData<T>(idata);
  AggregateUnaryInput unary_input(aggregate_input_data, idata.validity);
  for (auto& run : clustered.runs()) {
    auto& state = *reinterpret_cast<FirstState<T>*>(run.state);
    const auto* run_sel = run.sel;
    const auto run_count = run.count;
    FirstFunction<LAST, SKIP_NULLS>::template ClusteredOp<
      T, FirstState<T>, FirstFunction<LAST, SKIP_NULLS>>(
      state, input_data, unary_input, run_sel, *idata.sel, idata.validity, 0,
      run_count);
  }
}

template<typename T, bool LAST, bool SKIP_NULLS>
AggregateFunction GetFirstAggregateTemplated(const LogicalType& type) {
  auto result = AggregateFunction(
    {type}, type, AggregateFunction::StateSize<FirstState<T>>,
    AggregateFunction::StateInitialize<FirstState<T>,
                                       FirstFunction<LAST, SKIP_NULLS>>,
    AggregateFunction::UnaryScatterUpdate<FirstState<T>, T,
                                          FirstFunction<LAST, SKIP_NULLS>>,
    AggregateFunction::StateCombine<FirstState<T>,
                                    FirstFunction<LAST, SKIP_NULLS>>,
    AggregateFunction::StateFinalize<FirstState<T>, T,
                                     FirstFunction<LAST, SKIP_NULLS>>,
    FunctionNullHandling::DEFAULT_NULL_HANDLING,
    FirstFunctionClusterUpdate<T, LAST, SKIP_NULLS>);
  using OP = FirstFunction<LAST, SKIP_NULLS>;
  AggregateFunction::WireFrameKernels<
    AggregateUnaryFrameReader<FirstState<T>, T, OP>, FirstState<T>, T, OP>(
    result);
  AggregateFunction::WireStructStateType<FirstState<T>>(result);
  result.SetPlainStateValue<FirstState<T>>();
  return result;
}

template<bool LAST, bool SKIP_NULLS>
AggregateFunction GetFirstFunction(const LogicalType& type);

template<bool LAST, bool SKIP_NULLS>
AggregateFunction GetDecimalFirstFunction(const LogicalType& type) {
  D_ASSERT(type.id() == LogicalTypeId::DECIMAL);
  switch (type.InternalType()) {
    case PhysicalType::INT16:
      return GetFirstFunction<LAST, SKIP_NULLS>(LogicalType::SMALLINT);
    case PhysicalType::INT32:
      return GetFirstFunction<LAST, SKIP_NULLS>(LogicalType::INTEGER);
    case PhysicalType::INT64:
      return GetFirstFunction<LAST, SKIP_NULLS>(LogicalType::BIGINT);
    default:
      return GetFirstFunction<LAST, SKIP_NULLS>(LogicalType::HUGEINT);
  }
}
template<bool LAST, bool SKIP_NULLS>
AggregateFunction GetFirstFunction(const LogicalType& type) {
  if (type.id() == LogicalTypeId::DECIMAL) {
    type.Verify();
    AggregateFunction function =
      GetDecimalFirstFunction<LAST, SKIP_NULLS>(type);
    function.GetSignature().GetParameter(0).SetType(type);
    function.SetReturnType(type);
    return function;
  }
  switch (type.InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
      return GetFirstAggregateTemplated<int8_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::INT16:
      return GetFirstAggregateTemplated<int16_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::INT32:
      return GetFirstAggregateTemplated<int32_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::INT64:
      return GetFirstAggregateTemplated<int64_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::UINT8:
      return GetFirstAggregateTemplated<uint8_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::UINT16:
      return GetFirstAggregateTemplated<uint16_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::UINT32:
      return GetFirstAggregateTemplated<uint32_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::UINT64:
      return GetFirstAggregateTemplated<uint64_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::INT128:
      return GetFirstAggregateTemplated<hugeint_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::UINT128:
      return GetFirstAggregateTemplated<uhugeint_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::FLOAT:
      return GetFirstAggregateTemplated<float, LAST, SKIP_NULLS>(type);
    case PhysicalType::DOUBLE:
      return GetFirstAggregateTemplated<double, LAST, SKIP_NULLS>(type);
    case PhysicalType::INTERVAL:
      return GetFirstAggregateTemplated<interval_t, LAST, SKIP_NULLS>(type);
    case PhysicalType::VARCHAR:
      return AggregateFunction::UnaryAggregate<
        FirstStringState, string_t, string_t,
        FirstFunctionString<LAST, SKIP_NULLS>>(type, type);
    default: {
      using OP = FirstVectorFunction<LAST, SKIP_NULLS>;
      using STATE = FirstSortKeyState;
      auto fun = AggregateFunction(
        {type}, type, AggregateFunction::StateSize<STATE>,
        AggregateFunction::StateInitialize<STATE, OP>, OP::Update,
        AggregateFunction::StateCombine<STATE, OP>,
        AggregateFunction::StateVoidFinalize<STATE, OP>,
        FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, OP::Bind);
      AggregateFunction::WireStructStateType<STATE>(fun);
      return fun;
    }
  }
}

template<bool LAST, bool SKIP_NULLS>
std::unique_ptr<FunctionData> BindDecimalFirst(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  auto decimal_type = arguments[0]->GetReturnType();
  auto name = function.GetName();
  function.ReplaceImplementation(
    GetFirstFunction<LAST, SKIP_NULLS>(decimal_type));
  function.SetName(std::move(name));
  function.SetNeedsOrder(true);
  function.SetDistinctDependent(
    AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
  function.SetDirectRewriteCallback(RewriteOrderedFirst<LAST, SKIP_NULLS>);
  function.SetSingleValueIdentity(true);
  function.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
  function.SetReturnType(decimal_type);
  return nullptr;
}

template<bool LAST, bool SKIP_NULLS>
AggregateFunction GetFirstOperator(const LogicalType& type) {
  if (type.id() == LogicalTypeId::DECIMAL) {
    throw InternalException("FIXME: this shouldn't happen...");
  }
  return GetFirstFunction<LAST, SKIP_NULLS>(type);
}

template<bool LAST, bool SKIP_NULLS>
std::unique_ptr<FunctionData> BindFirst(BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  auto input_type = arguments[0]->GetReturnType();
  auto name = function.GetName();
  function.ReplaceImplementation(
    GetFirstOperator<LAST, SKIP_NULLS>(input_type));
  function.SetName(std::move(name));
  function.SetNeedsOrder(true);
  function.SetDistinctDependent(
    AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
  function.SetDirectRewriteCallback(RewriteOrderedFirst<LAST, SKIP_NULLS>);
  function.SetSingleValueIdentity(true);
  function.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
  return nullptr;
}

template<bool LAST, bool SKIP_NULLS>
void AddFirstOperator(AggregateFunctionSet& set) {
  AggregateFunction decimal_fun({}, LogicalTypeId::DECIMAL, nullptr, nullptr,
                                nullptr, nullptr, nullptr,
                                FunctionNullHandling::DEFAULT_NULL_HANDLING,
                                nullptr, BindDecimalFirst<LAST, SKIP_NULLS>);
  decimal_fun.GetSignature().AddParameter("arg", LogicalTypeId::DECIMAL);
  set.AddFunction(decimal_fun);

  AggregateFunction any_fun({}, LogicalType::ANY, nullptr, nullptr, nullptr,
                            nullptr, nullptr,
                            FunctionNullHandling::DEFAULT_NULL_HANDLING,
                            nullptr, BindFirst<LAST, SKIP_NULLS>);
  any_fun.GetSignature().AddParameter("arg", LogicalTypeId::ANY);
  set.AddFunction(any_fun);
}

}  // namespace

AggregateFunctionSet FirstFun::GetFunctions() {
  AggregateFunctionSet first("first");
  AddFirstOperator<false, false>(first);
  return first;
}

AggregateFunctionSet LastFun::GetFunctions() {
  AggregateFunctionSet last("last");
  AddFirstOperator<true, false>(last);
  return last;
}

AggregateFunctionSet AnyValueFun::GetFunctions() {
  AggregateFunctionSet any_value("any_value");
  AddFirstOperator<false, true>(any_value);
  return any_value;
}

}  // namespace duckdb
