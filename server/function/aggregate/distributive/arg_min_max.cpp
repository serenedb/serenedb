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

#include <bit>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/minmax_n_helpers.hpp"
#include "server/function/set.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

//! Assigns a value to the state, holding any extra information required to do
//! so. For non-string types this is empty and the assignment is a plain copy.
template<typename T>
struct ArgMinMaxValueAssign {
  void Assign(T& target, T new_value,
              AggregateInputData& aggregate_input_data) {
    target = new_value;
  }
};

//! Strings are stored in the arena allocator, re-using the previous allocation
//! when overwriting the value. The allocation size is kept here - it is not
//! part of the exported state.
template<>
struct ArgMinMaxValueAssign<string_t> {
  //! The size of the arena allocation for a non-inlined string value
  idx_t alloc_size;

  void Assign(string_t& target, string_t new_value,
              AggregateInputData& aggregate_input_data) {
    if (new_value.IsInlined() || aggregate_input_data.borrow_strings) {
      target = new_value;
      alloc_size = 0;
    } else {
      auto len = UnsafeNumericCast<idx_t>(new_value.GetSize());
      char* ptr;
      if (alloc_size >= len) {
        ptr = target.GetDataWriteable();
      } else {
        alloc_size = std::bit_ceil(len);
        ptr =
          char_ptr_cast(aggregate_input_data.allocator.Allocate(alloc_size));
      }
      memcpy(ptr, new_value.GetData(), len);
      target = string_t(ptr, len);
    }
  }
};

template<typename T>
inline void ArgMinMaxReadValue(Vector& result, T& arg, T& target) {
  target = arg;
}

template<>
inline void ArgMinMaxReadValue(Vector& result, string_t& arg,
                               string_t& target) {
  target = StringVector::CopyBlob(result, arg);
}

//! The aggregate state of arg_min/arg_max is nullable on two levels: the state
//! itself is NULL when no row has been recorded yet (is_set, the outer
//! optional), while the recorded "arg" and "by" values can themselves be NULL
//! (the inner optionals). Valid exported states are e.g. NULL, {'arg': NULL,
//! 'by': 42} and {'arg': 1, 'by': 42}.
template<typename A, typename B>
struct ArgMinMaxState {
  using ARG_TYPE = A;
  using BY_TYPE = B;

  static constexpr const char* STATE_NAMES[] = {"arg", "by"};
  //! Both values are exported with the corresponding runtime types of the bound
  //! function - e.g. the argument can be a DATE or BLOB value instead of the
  //! physical type it is stored as
  using STATE_TYPE = OptionalStateType<
    StructStateType<OptionalStateType<StateTypedValue<A, StateReturnType>>,
                    OptionalStateType<StateTypedValue<B, StateInputType<1>>>>>;

  A arg;
  //! Whether the recorded argument is valid (i.e. not NULL)
  bool arg_is_valid;
  B value;
  //! Whether the recorded "by" value is valid (i.e. not NULL)
  bool value_is_valid;
  //! Whether the state has been set (i.e. we have recorded a row)
  bool is_set;
  //! Assignment helpers - these hold the arena allocation size for string
  //! values (and are empty otherwise), and are not part of the exported state
  ArgMinMaxValueAssign<A> arg_assign;
  ArgMinMaxValueAssign<B> value_assign;

  void AssignArg(A input, AggregateInputData& aggregate_input_data) {
    arg_assign.Assign(arg, input, aggregate_input_data);
  }
  void AssignBy(B input, AggregateInputData& aggregate_input_data) {
    value_assign.Assign(value, input, aggregate_input_data);
  }
};

//! State for the vector arg_min/arg_max variants: the argument is stored as a
//! binary sort key, while the "by" value is typed - exported with the return
//! type and the second argument type of the bound function respectively.
template<OrderType ORDER, typename B>
struct ArgMinMaxVectorState : ArgMinMaxState<string_t, B> {
  using STATE_TYPE = OptionalStateType<
    StructStateType<OptionalStateType<StateSortKey<StateReturnType, ORDER>>,
                    OptionalStateType<StateTypedValue<B, StateInputType<1>>>>>;
};

//! State for the generic arg_min/arg_max variants: both the argument and the
//! "by" value are stored as binary sort keys.
template<OrderType ORDER>
struct ArgMinMaxSortKeyState : ArgMinMaxState<string_t, string_t> {
  using STATE_TYPE = OptionalStateType<
    StructStateType<OptionalStateType<StateSortKey<StateReturnType, ORDER>>,
                    OptionalStateType<StateSortKey<StateInputType<1>, ORDER>>>>;
};

template<typename COMPARATOR>
struct ArgMinMaxBase {
  static constexpr bool PLAIN_STATE = true;

  template<typename A_TYPE, typename B_TYPE, typename STATE>
  static void Assign(STATE& state, const A_TYPE& x, const B_TYPE& y,
                     const bool x_null, const bool y_null,
                     AggregateInputData& aggregate_input_data) {
    D_ASSERT(aggregate_input_data.bind_data);
    const auto& bind_data =
      downCast<ArgMinMaxFunctionData>(*aggregate_input_data.bind_data);

    if (bind_data.null_handling == ArgMinMaxNullHandling::IGNORE_ANY_NULL) {
      state.arg_is_valid = true;
      state.value_is_valid = true;
      state.AssignArg(x, aggregate_input_data);
      state.AssignBy(y, aggregate_input_data);
    } else {
      state.arg_is_valid = !x_null;
      state.value_is_valid = !y_null;
      if (state.arg_is_valid) {
        state.AssignArg(x, aggregate_input_data);
      }
      if (state.value_is_valid) {
        state.AssignBy(y, aggregate_input_data);
      }
    }
  }

  template<typename A_TYPE, typename B_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const A_TYPE& x, const B_TYPE& y,
                        AggregateBinaryInput& binary) {
    D_ASSERT(binary.input.bind_data);
    const auto& bind_data =
      downCast<ArgMinMaxFunctionData>(*binary.input.bind_data);
    if (!state.is_set) {
      if (bind_data.null_handling == ArgMinMaxNullHandling::IGNORE_ANY_NULL &&
          binary.left_mask.RowIsValid(binary.lidx) &&
          binary.right_mask.RowIsValid(binary.ridx)) {
        Assign(state, x, y, !binary.left_mask.RowIsValid(binary.lidx),
               !binary.right_mask.RowIsValid(binary.ridx), binary.input);
        state.is_set = true;
        return;
      }
      if (bind_data.null_handling == ArgMinMaxNullHandling::HANDLE_ARG_NULL &&
          binary.right_mask.RowIsValid(binary.ridx)) {
        Assign(state, x, y, !binary.left_mask.RowIsValid(binary.lidx),
               !binary.right_mask.RowIsValid(binary.ridx), binary.input);
        state.is_set = true;
        return;
      }
      if (bind_data.null_handling == ArgMinMaxNullHandling::HANDLE_ANY_NULL) {
        Assign(state, x, y, !binary.left_mask.RowIsValid(binary.lidx),
               !binary.right_mask.RowIsValid(binary.ridx), binary.input);
        state.is_set = true;
      }
    } else {
      OP::template Execute<A_TYPE, B_TYPE, STATE>(state, x, y, binary);
    }
  }

  template<typename A_TYPE, typename B_TYPE, typename STATE>
  static void Execute(STATE& state, A_TYPE x_data, B_TYPE y_data,
                      AggregateBinaryInput& binary) {
    D_ASSERT(binary.input.bind_data);
    const auto& bind_data =
      downCast<ArgMinMaxFunctionData>(*binary.input.bind_data);

    if (binary.right_mask.RowIsValid(binary.ridx) &&
        (!state.value_is_valid || COMPARATOR::Operation(y_data, state.value))) {
      if (bind_data.null_handling != ArgMinMaxNullHandling::IGNORE_ANY_NULL ||
          binary.left_mask.RowIsValid(binary.lidx)) {
        Assign(state, x_data, y_data, !binary.left_mask.RowIsValid(binary.lidx),
               false, binary.input);
      }
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggregate_input_data) {
    if (!source.is_set) {
      return;
    }

    if (!target.is_set ||
        (source.value_is_valid &&
         (!target.value_is_valid ||
          COMPARATOR::Operation(source.value, target.value)))) {
      Assign(target, source.arg, source.value, !source.arg_is_valid,
             !source.value_is_valid, aggregate_input_data);
      target.is_set = true;
    }
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set || !state.arg_is_valid) {
      finalize_data.ReturnNull();
    } else {
      ArgMinMaxReadValue<T>(finalize_data.result, state.arg, target);
    }
  }

  static bool IgnoreNull() { return false; }

  template<ArgMinMaxNullHandling NULL_HANDLING>
  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& context = input.GetClientContext();
    auto& function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();
    if (arguments[1]->GetReturnType().InternalType() == PhysicalType::VARCHAR) {
      ExpressionBinder::PushCollation(context, arguments[1],
                                      arguments[1]->GetReturnType());
    }
    function.GetArguments()[0] = arguments[0]->GetReturnType();
    function.GetArguments()[1] = arguments[1]->GetReturnType();
    function.SetReturnType(arguments[0]->GetReturnType());

    auto function_data = std::make_unique<ArgMinMaxFunctionData>(NULL_HANDLING);
    return std::unique_ptr<FunctionData>(std::move(function_data));
  }
};

struct SpecializedGenericArgMinMaxState {
  static bool CreateExtraState() {
    // nop extra state
    return false;
  }

  static void PrepareData(const Vector& by, bool&,
                          UnifiedVectorFormat& result) {
    by.ToUnifiedFormat(result);
  }
};

template<OrderType ORDER_TYPE>
struct GenericArgMinMaxState {
  static Vector CreateExtraState() { return Vector(LogicalType::BLOB); }

  static void PrepareData(const Vector& by, Vector& extra_state,
                          UnifiedVectorFormat& result) {
    OrderModifiers modifiers(ORDER_TYPE, OrderByNullType::NULLS_LAST);
    CreateSortKeyHelpers::CreateSortKeyWithValidity(by, extra_state, modifiers,
                                                    by.size());
    extra_state.ToUnifiedFormat(result);
  }
};

template<typename COMPARATOR, OrderType ORDER_TYPE,
         typename UPDATE_TYPE = SpecializedGenericArgMinMaxState>
struct VectorArgMinMaxBase : ArgMinMaxBase<COMPARATOR> {
  static constexpr OrderType ORDER = ORDER_TYPE;

  template<typename STATE>
  static void Update(Vector inputs[], AggregateInputData& aggregate_input_data,
                     idx_t input_count, Vector& state_vector, idx_t count) {
    D_ASSERT(aggregate_input_data.bind_data);
    const auto& bind_data =
      downCast<ArgMinMaxFunctionData>(*aggregate_input_data.bind_data);

    auto& arg = inputs[0];
    UnifiedVectorFormat adata;
    arg.ToUnifiedFormat(adata);

    using BY_TYPE = typename STATE::BY_TYPE;
    auto& by = inputs[1];
    UnifiedVectorFormat bdata;
    auto extra_state = UPDATE_TYPE::CreateExtraState();
    UPDATE_TYPE::PrepareData(by, extra_state, bdata);
    const auto bys = UnifiedVectorFormat::GetData<BY_TYPE>(bdata);

    UnifiedVectorFormat sdata;
    state_vector.ToUnifiedFormat(sdata);

    STATE* last_state = nullptr;
    sel_t assign_sel[STANDARD_VECTOR_SIZE];
    idx_t assign_count = 0;

    auto states = UnifiedVectorFormat::GetData<STATE*>(sdata);
    for (idx_t i = 0; i < count; i++) {
      const auto sidx = sdata.sel->get_index(i);
      auto& state = *states[sidx];

      const auto aidx = adata.sel->get_index(i);
      const auto arg_null = !adata.validity.RowIsValid(aidx);

      if (bind_data.null_handling == ArgMinMaxNullHandling::IGNORE_ANY_NULL &&
          arg_null) {
        continue;
      }

      const auto bidx = bdata.sel->get_index(i);

      if (!bdata.validity.RowIsValid(bidx)) {
        if (bind_data.null_handling == ArgMinMaxNullHandling::HANDLE_ANY_NULL &&
            !state.is_set) {
          state.is_set = true;
          state.value_is_valid = false;
          state.arg_is_valid = !arg_null;
          if (!arg_null) {
            if (&state == last_state) {
              assign_count--;
            }
            assign_sel[assign_count++] = UnsafeNumericCast<sel_t>(i);
            last_state = &state;
          }
        }
        continue;
      }

      const auto bval = bys[bidx];

      if (!state.is_set || !state.value_is_valid ||
          COMPARATOR::template Operation<BY_TYPE>(bval, state.value)) {
        state.AssignBy(bval, aggregate_input_data);
        state.value_is_valid = true;
        state.arg_is_valid = !arg_null;
        // micro-adaptivity: it is common we overwrite the same state repeatedly
        // e.g. when running arg_max(val, ts) and ts is sorted in ascending
        // order this check essentially says: "if we are overriding the same
        // state as the last row, the last write was pointless" hence we skip
        // the last write altogether
        if (!arg_null) {
          if (&state == last_state) {
            assign_count--;
          }
          assign_sel[assign_count++] = UnsafeNumericCast<sel_t>(i);
          last_state = &state;
        }
        state.is_set = true;
      }
    }
    if (assign_count == 0) {
      // no need to assign anything: nothing left to do
      return;
    }
    Vector sort_key(LogicalType::BLOB);
    auto modifiers = OrderModifiers(ORDER_TYPE, OrderByNullType::NULLS_LAST);
    // slice with a selection vector and generate sort keys
    SelectionVector sel(assign_sel, assign_count);
    Vector sliced_input(arg, sel, assign_count);
    CreateSortKeyHelpers::CreateExactSortKey(sliced_input, sliced_input.size(),
                                             modifiers, sort_key);
    auto sort_key_data = FlatVector::GetData<string_t>(sort_key);

    // now assign sort keys
    for (idx_t i = 0; i < assign_count; i++) {
      const auto sidx = sdata.sel->get_index(sel.get_index(i));
      auto& state = *states[sidx];
      state.AssignArg(sort_key_data[i], aggregate_input_data);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggregate_input_data) {
    if (!source.is_set) {
      return;
    }
    if (!target.is_set ||
        (source.value_is_valid &&
         (!target.value_is_valid ||
          COMPARATOR::Operation(source.value, target.value)))) {
      target.value_is_valid = source.value_is_valid;
      if (target.value_is_valid) {
        target.AssignBy(source.value, aggregate_input_data);
      }
      target.arg_is_valid = source.arg_is_valid;
      if (target.arg_is_valid) {
        target.AssignArg(source.arg, aggregate_input_data);
      }
      target.is_set = true;
    }
  }

  template<typename STATE>
  static void Finalize(STATE& state, AggregateFinalizeData& finalize_data) {
    if (!state.is_set || !state.arg_is_valid) {
      finalize_data.ReturnNull();
    } else {
      CreateSortKeyHelpers::DecodeSortKey(
        state.arg, finalize_data.result, finalize_data.result_idx,
        OrderModifiers(ORDER_TYPE, OrderByNullType::NULLS_LAST));
    }
  }

  template<ArgMinMaxNullHandling NULL_HANDLING>
  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& context = input.GetClientContext();
    auto& function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();
    ExpressionBinder::PushCollation(context, arguments[1],
                                    arguments[1]->GetReturnType());
    function.GetArguments()[0] = arguments[0]->GetReturnType();
    function.GetArguments()[1] = arguments[1]->GetReturnType();
    function.SetReturnType(arguments[0]->GetReturnType());

    auto function_data = std::make_unique<ArgMinMaxFunctionData>(NULL_HANDLING);
    return std::unique_ptr<FunctionData>(std::move(function_data));
  }
};

template<typename OP>
bind_aggregate_function_t GetBindFunction(
  const ArgMinMaxNullHandling null_handling) {
  switch (null_handling) {
    case ArgMinMaxNullHandling::HANDLE_ARG_NULL:
      return OP::template Bind<ArgMinMaxNullHandling::HANDLE_ARG_NULL>;
    case ArgMinMaxNullHandling::HANDLE_ANY_NULL:
      return OP::template Bind<ArgMinMaxNullHandling::HANDLE_ANY_NULL>;
    default:
      return OP::template Bind<ArgMinMaxNullHandling::IGNORE_ANY_NULL>;
  }
}

template<typename OP>
AggregateFunction GetGenericArgMinMaxFunction(
  const ArgMinMaxNullHandling null_handling) {
  using STATE = ArgMinMaxSortKeyState<OP::ORDER>;
  auto bind = GetBindFunction<OP>(null_handling);
  auto function = AggregateFunction(
    {}, LogicalType::ANY, AggregateFunction::StateSize<STATE>,
    AggregateFunction::StateInitialize<STATE, OP>, OP::template Update<STATE>,
    AggregateFunction::StateCombine<STATE, OP>,
    AggregateFunction::StateVoidFinalize<STATE, OP>, nullptr, bind);
  function.GetSignature()
    .AddParameter("arg", LogicalType::ANY)
    .AddParameter("val", LogicalType::ANY);
  AggregateFunction::WireStructStateType<STATE>(function);
  function.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
  return function;
}

template<typename OP, typename ARG_TYPE, typename BY_TYPE>
AggregateFunction GetVectorArgMinMaxFunctionInternal(
  const LogicalType& by_type, const LogicalType& type,
  const ArgMinMaxNullHandling null_handling) {
  using STATE = ArgMinMaxVectorState<OP::ORDER, BY_TYPE>;
  auto bind = GetBindFunction<OP>(null_handling);
  auto function = AggregateFunction(
    {}, type, AggregateFunction::StateSize<STATE>,
    AggregateFunction::StateInitialize<STATE, OP>, OP::template Update<STATE>,
    AggregateFunction::StateCombine<STATE, OP>,
    AggregateFunction::StateVoidFinalize<STATE, OP>, nullptr, bind);
  function.GetSignature()
    .AddParameter("arg", type)
    .AddParameter("val", by_type);
  AggregateFunction::WireStructStateType<STATE>(function);
  function.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
  return function;
}

template<typename OP, typename ARG_TYPE>
AggregateFunction GetVectorArgMinMaxFunctionBy(
  const LogicalType& by_type, const LogicalType& type,
  const ArgMinMaxNullHandling null_handling) {
  switch (by_type.InternalType()) {
    case PhysicalType::INT32:
      return GetVectorArgMinMaxFunctionInternal<OP, ARG_TYPE, int32_t>(
        by_type, type, null_handling);
    case PhysicalType::INT64:
      return GetVectorArgMinMaxFunctionInternal<OP, ARG_TYPE, int64_t>(
        by_type, type, null_handling);
    case PhysicalType::INT128:
      return GetVectorArgMinMaxFunctionInternal<OP, ARG_TYPE, hugeint_t>(
        by_type, type, null_handling);
    case PhysicalType::DOUBLE:
      return GetVectorArgMinMaxFunctionInternal<OP, ARG_TYPE, double>(
        by_type, type, null_handling);
    case PhysicalType::VARCHAR:
      return GetVectorArgMinMaxFunctionInternal<OP, ARG_TYPE, string_t>(
        by_type, type, null_handling);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented arg_min/arg_max aggregate"));
  }
}

const std::vector<LogicalType> ArgMaxByTypes() {
  std::vector<LogicalType> types = {
    LogicalType::INTEGER,   LogicalType::BIGINT,       LogicalType::HUGEINT,
    LogicalType::DOUBLE,    LogicalType::VARCHAR,      LogicalType::DATE,
    LogicalType::TIMESTAMP, LogicalType::TIMESTAMP_TZ, LogicalType::BLOB};
  return types;
}

template<typename OP, typename ARG_TYPE>
void AddVectorArgMinMaxFunctionBy(AggregateFunctionSet& fun,
                                  const LogicalType& type,
                                  const ArgMinMaxNullHandling null_handling) {
  auto by_types = ArgMaxByTypes();
  for (const auto& by_type : by_types) {
    fun.AddFunction(
      GetVectorArgMinMaxFunctionBy<OP, ARG_TYPE>(by_type, type, null_handling));
  }
}

template<typename OP, typename ARG_TYPE, typename BY_TYPE>
AggregateFunction GetArgMinMaxFunctionInternal(
  const LogicalType& by_type, const LogicalType& type,
  const ArgMinMaxNullHandling null_handling) {
  using STATE = ArgMinMaxState<ARG_TYPE, BY_TYPE>;
  auto function =
    AggregateFunction::BinaryAggregate<STATE, ARG_TYPE, BY_TYPE, ARG_TYPE, OP>(
      type, by_type, type);
  function.GetSignature().GetParameter(0).SetName("arg");
  function.GetSignature().GetParameter(1).SetName("val");
  function.SetBindCallback(GetBindFunction<OP>(null_handling));
  function.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
  return function;
}

template<typename OP, typename ARG_TYPE>
AggregateFunction GetArgMinMaxFunctionBy(
  const LogicalType& by_type, const LogicalType& type,
  const ArgMinMaxNullHandling null_handling) {
  switch (by_type.InternalType()) {
    case PhysicalType::INT32:
      return GetArgMinMaxFunctionInternal<OP, ARG_TYPE, int32_t>(by_type, type,
                                                                 null_handling);
    case PhysicalType::INT64:
      return GetArgMinMaxFunctionInternal<OP, ARG_TYPE, int64_t>(by_type, type,
                                                                 null_handling);
    case PhysicalType::INT128:
      return GetArgMinMaxFunctionInternal<OP, ARG_TYPE, hugeint_t>(
        by_type, type, null_handling);
    case PhysicalType::DOUBLE:
      return GetArgMinMaxFunctionInternal<OP, ARG_TYPE, double>(by_type, type,
                                                                null_handling);
    case PhysicalType::VARCHAR:
      return GetArgMinMaxFunctionInternal<OP, ARG_TYPE, string_t>(
        by_type, type, null_handling);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented arg_min/arg_max by aggregate"));
  }
}

template<typename OP, typename ARG_TYPE>
void AddArgMinMaxFunctionBy(AggregateFunctionSet& fun, const LogicalType& type,
                            ArgMinMaxNullHandling null_handling) {
  auto by_types = ArgMaxByTypes();
  for (const auto& by_type : by_types) {
    fun.AddFunction(
      GetArgMinMaxFunctionBy<OP, ARG_TYPE>(by_type, type, null_handling));
  }
}

template<typename OP>
AggregateFunction GetDecimalArgMinMaxFunction(
  const LogicalType& by_type, const LogicalType& type,
  ArgMinMaxNullHandling null_handling) {
  D_ASSERT(type.id() == LogicalTypeId::DECIMAL);
  switch (type.InternalType()) {
    case PhysicalType::INT16:
      return GetArgMinMaxFunctionBy<OP, int16_t>(by_type, type, null_handling);
    case PhysicalType::INT32:
      return GetArgMinMaxFunctionBy<OP, int32_t>(by_type, type, null_handling);
    case PhysicalType::INT64:
      return GetArgMinMaxFunctionBy<OP, int64_t>(by_type, type, null_handling);
    default:
      return GetArgMinMaxFunctionBy<OP, hugeint_t>(by_type, type,
                                                   null_handling);
  }
}

template<typename OP, ArgMinMaxNullHandling NULL_HANDLING>
std::unique_ptr<FunctionData> BindDecimalArgMinMax(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto decimal_type = arguments[0]->GetReturnType();
  auto by_type = arguments[1]->GetReturnType();

  // To avoid a combinatorial explosion, cast the ordering argument to one from
  // the list
  auto by_types = ArgMaxByTypes();
  idx_t best_target = DConstants::INVALID_INDEX;
  int64_t lowest_cost = std::numeric_limits<int64_t>::max();
  for (idx_t i = 0; i < by_types.size(); ++i) {
    // Before falling back to casting, check for a physical type match for the
    // by_type
    if (by_types[i].InternalType() == by_type.InternalType()) {
      lowest_cost = 0;
      best_target = DConstants::INVALID_INDEX;
      break;
    }

    const auto cast_cost =
      CastFunctionSet::Get().ImplicitCastCost(by_type, by_types[i]);
    if (cast_cost >= 0 && cast_cost < lowest_cost) {
      lowest_cost = cast_cost;
      best_target = i;
    }
  }

  if (best_target != DConstants::INVALID_INDEX) {
    by_type = by_types[best_target];
  }

  auto name = function.GetName();
  function.ReplaceImplementation(
    GetDecimalArgMinMaxFunction<OP>(by_type, decimal_type, NULL_HANDLING));
  function.SetName(std::move(name));
  function.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
  function.SetReturnType(decimal_type);

  auto function_data = std::make_unique<ArgMinMaxFunctionData>(NULL_HANDLING);
  return std::unique_ptr<FunctionData>(std::move(function_data));
}

template<typename OP>
void AddDecimalArgMinMaxFunctionBy(AggregateFunctionSet& fun,
                                   const LogicalType& by_type,
                                   const ArgMinMaxNullHandling null_handling) {
  bind_aggregate_function_t bind =
    BindDecimalArgMinMax<OP, ArgMinMaxNullHandling::IGNORE_ANY_NULL>;
  switch (null_handling) {
    case ArgMinMaxNullHandling::IGNORE_ANY_NULL:
      bind = BindDecimalArgMinMax<OP, ArgMinMaxNullHandling::IGNORE_ANY_NULL>;
      break;
    case ArgMinMaxNullHandling::HANDLE_ARG_NULL:
      bind = BindDecimalArgMinMax<OP, ArgMinMaxNullHandling::HANDLE_ARG_NULL>;
      break;
    case ArgMinMaxNullHandling::HANDLE_ANY_NULL:
      bind = BindDecimalArgMinMax<OP, ArgMinMaxNullHandling::HANDLE_ANY_NULL>;
      break;
  }
  AggregateFunction function({}, LogicalTypeId::DECIMAL, nullptr, nullptr,
                             nullptr, nullptr, nullptr, nullptr, bind);
  function.GetSignature()
    .AddParameter("arg", LogicalTypeId::DECIMAL)
    .AddParameter("val", by_type);
  fun.AddFunction(function);
}

template<typename OP>
void AddGenericArgMinMaxFunction(AggregateFunctionSet& fun,
                                 const ArgMinMaxNullHandling null_handling) {
  fun.AddFunction(GetGenericArgMinMaxFunction<OP>(null_handling));
}

template<typename COMPARATOR, OrderType ORDER_TYPE>
void AddArgMinMaxFunctions(AggregateFunctionSet& fun,
                           const ArgMinMaxNullHandling null_handling) {
  using GENERIC_VECTOR_OP =
    VectorArgMinMaxBase<LessThan, ORDER_TYPE,
                        GenericArgMinMaxState<ORDER_TYPE>>;
  using OP = ArgMinMaxBase<COMPARATOR>;
  using VECTOR_OP = VectorArgMinMaxBase<COMPARATOR, ORDER_TYPE>;
  AddArgMinMaxFunctionBy<OP, int32_t>(fun, LogicalType::INTEGER, null_handling);
  AddArgMinMaxFunctionBy<OP, int64_t>(fun, LogicalType::BIGINT, null_handling);
  AddArgMinMaxFunctionBy<OP, double>(fun, LogicalType::DOUBLE, null_handling);
  AddArgMinMaxFunctionBy<OP, string_t>(fun, LogicalType::VARCHAR,
                                       null_handling);
  AddArgMinMaxFunctionBy<OP, date_t>(fun, LogicalType::DATE, null_handling);
  AddArgMinMaxFunctionBy<OP, timestamp_t>(fun, LogicalType::TIMESTAMP,
                                          null_handling);
  AddArgMinMaxFunctionBy<OP, timestamp_t>(fun, LogicalType::TIMESTAMP_TZ,
                                          null_handling);
  AddArgMinMaxFunctionBy<OP, string_t>(fun, LogicalType::BLOB, null_handling);

  auto by_types = ArgMaxByTypes();
  for (const auto& by_type : by_types) {
    AddDecimalArgMinMaxFunctionBy<OP>(fun, by_type, null_handling);
  }

  AddVectorArgMinMaxFunctionBy<VECTOR_OP, string_t>(fun, LogicalType::ANY,
                                                    null_handling);

  // we always use LessThan when using sort keys because the ORDER_TYPE takes
  // care of selecting the lowest or highest
  AddGenericArgMinMaxFunction<GENERIC_VECTOR_OP>(fun, null_handling);
}

//------------------------------------------------------------------------------
// ArgMinMax(N) Function
//------------------------------------------------------------------------------
//------------------------------------------------------------------------------
// State
//------------------------------------------------------------------------------

template<typename A, typename B, typename COMPARATOR>
struct ArgMinMaxNState {
  using VAL_TYPE = A;
  using ARG_TYPE = B;

  BestNValues<typename ARG_TYPE::TYPE, typename VAL_TYPE::TYPE, COMPARATOR>
    best;
};

//------------------------------------------------------------------------------
// Operation
//------------------------------------------------------------------------------
template<typename STATE>
struct ArgMinMaxNRows {
  ArgMinMaxNRows(Vector inputs[], AggregateInputData& aggr_input)
    : allocator(aggr_input.allocator) {
    D_ASSERT(aggr_input.bind_data);
    const auto& bind_data =
      downCast<ArgMinMaxFunctionData>(*aggr_input.bind_data);
    D_ASSERT(bind_data.null_handling != ArgMinMaxNullHandling::HANDLE_ARG_NULL);
    skips_nulls =
      bind_data.null_handling == ArgMinMaxNullHandling::IGNORE_ANY_NULL;
    STATE::VAL_TYPE::PrepareData(inputs[0], val_extra_state, vals,
                                 bind_data.nulls_last);
    STATE::ARG_TYPE::PrepareData(inputs[1], arg_extra_state, args,
                                 bind_data.nulls_last);
    inputs[2].ToUnifiedFormat(counts);
  }

  void Insert(STATE& state, const idx_t row) {
    const auto arg_idx = args.sel->get_index(row);
    const auto val_idx = vals.sel->get_index(row);
    if (skips_nulls && (!args.validity.RowIsValid(arg_idx) ||
                        !vals.validity.RowIsValid(val_idx))) {
      return;
    }
    if (!state.best.IsInitialized()) {
      MinMaxNOperation::InitializeState(state, counts, row, "arg_min/arg_max");
    }
    const auto arg = STATE::ARG_TYPE::Create(args, arg_idx);
    if (!state.best.Rejects(arg)) {
      state.best.Insert(allocator, arg, STATE::VAL_TYPE::Create(vals, val_idx));
    }
  }

  ArenaAllocator& allocator;
  bool skips_nulls;
  typename STATE::VAL_TYPE::EXTRA_STATE val_extra_state =
    STATE::VAL_TYPE::CreateExtraState();
  typename STATE::ARG_TYPE::EXTRA_STATE arg_extra_state =
    STATE::ARG_TYPE::CreateExtraState();
  UnifiedVectorFormat vals;
  UnifiedVectorFormat args;
  UnifiedVectorFormat counts;
};

//------------------------------------------------------------------------------
// Bind
//------------------------------------------------------------------------------
template<typename VAL_TYPE, typename ARG_TYPE, typename COMPARATOR>
void SpecializeArgMinMaxNFunction(BoundAggregateFunction& function) {
  using STATE = ArgMinMaxNState<VAL_TYPE, ARG_TYPE, COMPARATOR>;
  MinMaxNOperation::SetCallbacks<STATE, ArgMinMaxNRows<STATE>>(function);
}

template<typename VAL_TYPE, typename COMPARATOR>
void SpecializeArgMinMaxNFunction(PhysicalType arg_type,
                                  BoundAggregateFunction& function) {
  switch (arg_type) {
    case PhysicalType::VARCHAR:
      SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxStringValue, COMPARATOR>(
        function);
      break;
    case PhysicalType::INT32:
      SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxFixedValue<int32_t>,
                                   COMPARATOR>(function);
      break;
    case PhysicalType::INT64:
      SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxFixedValue<int64_t>,
                                   COMPARATOR>(function);
      break;
    case PhysicalType::FLOAT:
      SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxFixedValue<float>,
                                   COMPARATOR>(function);
      break;
    case PhysicalType::DOUBLE:
      SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxFixedValue<double>,
                                   COMPARATOR>(function);
      break;
    case PhysicalType::INT128:
      SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxFixedValue<hugeint_t>,
                                   COMPARATOR>(function);
      break;
    case PhysicalType::UINT128:
      SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxFixedValue<uhugeint_t>,
                                   COMPARATOR>(function);
      break;
    case PhysicalType::INTERVAL:
      SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxFixedValue<interval_t>,
                                   COMPARATOR>(function);
      break;
    default:
      if (MinMaxWidenedValue::CanWiden(arg_type)) {
        SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxWidenedValue, COMPARATOR>(
          function);
      } else {
        SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxSortKey, COMPARATOR>(
          function);
      }
      break;
  }
}

template<typename COMPARATOR>
void SpecializeArgMinMaxNFunction(PhysicalType val_type, PhysicalType arg_type,
                                  BoundAggregateFunction& function) {
  switch (val_type) {
    case PhysicalType::VARCHAR:
      SpecializeArgMinMaxNFunction<MinMaxStringValue, COMPARATOR>(arg_type,
                                                                  function);
      break;
    case PhysicalType::INT32:
      SpecializeArgMinMaxNFunction<MinMaxFixedValue<int32_t>, COMPARATOR>(
        arg_type, function);
      break;
    case PhysicalType::INT64:
      SpecializeArgMinMaxNFunction<MinMaxFixedValue<int64_t>, COMPARATOR>(
        arg_type, function);
      break;
    case PhysicalType::FLOAT:
      SpecializeArgMinMaxNFunction<MinMaxFixedValue<float>, COMPARATOR>(
        arg_type, function);
      break;
    case PhysicalType::DOUBLE:
      SpecializeArgMinMaxNFunction<MinMaxFixedValue<double>, COMPARATOR>(
        arg_type, function);
      break;
    default:
      SpecializeArgMinMaxNFunction<MinMaxFallbackValue, COMPARATOR>(arg_type,
                                                                    function);
      break;
  }
}

template<typename VAL_TYPE, bool NULLS_LAST, typename COMPARATOR>
void SpecializeArgMinMaxNullNFunction(PhysicalType arg_type,
                                      BoundAggregateFunction& function) {
  switch (arg_type) {
    case PhysicalType::VARCHAR:
      SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxSortKey, COMPARATOR>(
        function);
      break;
    case PhysicalType::INT32:
      SpecializeArgMinMaxNFunction<
        VAL_TYPE, MinMaxFixedValueOrNull<int32_t, NULLS_LAST>, COMPARATOR>(
        function);
      break;
    case PhysicalType::INT64:
      SpecializeArgMinMaxNFunction<
        VAL_TYPE, MinMaxFixedValueOrNull<int64_t, NULLS_LAST>, COMPARATOR>(
        function);
      break;
    case PhysicalType::FLOAT:
      SpecializeArgMinMaxNFunction<
        VAL_TYPE, MinMaxFixedValueOrNull<float, NULLS_LAST>, COMPARATOR>(
        function);
      break;
    case PhysicalType::DOUBLE:
      SpecializeArgMinMaxNFunction<
        VAL_TYPE, MinMaxFixedValueOrNull<double, NULLS_LAST>, COMPARATOR>(
        function);
      break;
    case PhysicalType::INT128:
      SpecializeArgMinMaxNFunction<
        VAL_TYPE, MinMaxFixedValueOrNull<hugeint_t, NULLS_LAST>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT128:
      SpecializeArgMinMaxNFunction<
        VAL_TYPE, MinMaxFixedValueOrNull<uhugeint_t, NULLS_LAST>, COMPARATOR>(
        function);
      break;
    case PhysicalType::INTERVAL:
      SpecializeArgMinMaxNFunction<
        VAL_TYPE, MinMaxFixedValueOrNull<interval_t, NULLS_LAST>, COMPARATOR>(
        function);
      break;
    default:
      if (MinMaxWidenedValue::CanWiden(arg_type)) {
        SpecializeArgMinMaxNFunction<
          VAL_TYPE, MinMaxWidenedValueOrNull<NULLS_LAST>, COMPARATOR>(function);
      } else {
        SpecializeArgMinMaxNFunction<VAL_TYPE, MinMaxSortKey, COMPARATOR>(
          function);
      }
      break;
  }
}

template<bool NULLS_LAST, typename COMPARATOR>
void SpecializeArgMinMaxNullNFunction(PhysicalType val_type,
                                      PhysicalType arg_type,
                                      BoundAggregateFunction& function) {
  switch (val_type) {
    case PhysicalType::VARCHAR:
      SpecializeArgMinMaxNullNFunction<MinMaxFallbackValue, NULLS_LAST,
                                       COMPARATOR>(arg_type, function);
      break;
    case PhysicalType::INT32:
      SpecializeArgMinMaxNullNFunction<
        MinMaxFixedValueOrNull<int32_t, NULLS_LAST>, NULLS_LAST, COMPARATOR>(
        arg_type, function);
      break;
    case PhysicalType::INT64:
      SpecializeArgMinMaxNullNFunction<
        MinMaxFixedValueOrNull<int64_t, NULLS_LAST>, NULLS_LAST, COMPARATOR>(
        arg_type, function);
      break;
    case PhysicalType::FLOAT:
      SpecializeArgMinMaxNullNFunction<
        MinMaxFixedValueOrNull<float, NULLS_LAST>, NULLS_LAST, COMPARATOR>(
        arg_type, function);
      break;
    case PhysicalType::DOUBLE:
      SpecializeArgMinMaxNullNFunction<
        MinMaxFixedValueOrNull<double, NULLS_LAST>, NULLS_LAST, COMPARATOR>(
        arg_type, function);
      break;
    default:
      SpecializeArgMinMaxNullNFunction<MinMaxFallbackValue, NULLS_LAST,
                                       COMPARATOR>(arg_type, function);
      break;
  }
}

template<ArgMinMaxNullHandling NULL_HANDLING, bool NULLS_LAST,
         typename COMPARATOR>
std::unique_ptr<FunctionData> ArgMinMaxNBind(
  BindAggregateFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  for (auto& arg : arguments) {
    if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      throw irs::ParameterNotResolved{};
    }
  }
  ExpressionBinder::PushCollation(context, arguments[1],
                                  arguments[1]->GetReturnType());

  const auto val_type = arguments[0]->GetReturnType().InternalType();
  const auto arg_type = arguments[1]->GetReturnType().InternalType();
  function.SetReturnType(LogicalType::LIST(arguments[0]->GetReturnType()));

  // Specialize the function based on the input types
  auto function_data =
    std::make_unique<ArgMinMaxFunctionData>(NULL_HANDLING, NULLS_LAST);
  if (NULL_HANDLING != ArgMinMaxNullHandling::IGNORE_ANY_NULL) {
    SpecializeArgMinMaxNullNFunction<NULLS_LAST, COMPARATOR>(val_type, arg_type,
                                                             function);
  } else {
    SpecializeArgMinMaxNFunction<COMPARATOR>(val_type, arg_type, function);
  }

  return std::unique_ptr<FunctionData>(std::move(function_data));
}

template<ArgMinMaxNullHandling NULL_HANDLING, bool NULLS_LAST,
         typename COMPARATOR>
void AddArgMinMaxNFunction(AggregateFunctionSet& set) {
  AggregateFunction function(
    {}, LogicalType::LIST(LogicalType::ANY), nullptr, nullptr, nullptr, nullptr,
    nullptr, nullptr, ArgMinMaxNBind<NULL_HANDLING, NULLS_LAST, COMPARATOR>);
  function.GetSignature()
    .AddParameter("arg", LogicalTypeId::ANY)
    .AddParameter("val", LogicalTypeId::ANY)
    .AddParameter("n", LogicalType::BIGINT);

  set.AddFunction(function);
}

}  // namespace

//------------------------------------------------------------------------------
// Function Registration
//------------------------------------------------------------------------------

AggregateFunctionSet ArgMinFun::GetFunctions() {
  AggregateFunctionSet fun;
  AddArgMinMaxFunctions<LessThan, OrderType::ASCENDING>(
    fun, ArgMinMaxNullHandling::IGNORE_ANY_NULL);
  AddArgMinMaxNFunction<ArgMinMaxNullHandling::IGNORE_ANY_NULL, true, LessThan>(
    fun);
  return fun;
}

AggregateFunctionSet ArgMaxFun::GetFunctions() {
  AggregateFunctionSet fun;
  AddArgMinMaxFunctions<GreaterThan, OrderType::DESCENDING>(
    fun, ArgMinMaxNullHandling::IGNORE_ANY_NULL);
  AddArgMinMaxNFunction<ArgMinMaxNullHandling::IGNORE_ANY_NULL, false,
                        GreaterThan>(fun);
  return fun;
}

AggregateFunctionSet ArgMinNullFun::GetFunctions() {
  AggregateFunctionSet fun;
  AddArgMinMaxFunctions<LessThan, OrderType::ASCENDING>(
    fun, ArgMinMaxNullHandling::HANDLE_ARG_NULL);
  return fun;
}

AggregateFunctionSet ArgMaxNullFun::GetFunctions() {
  AggregateFunctionSet fun;
  AddArgMinMaxFunctions<GreaterThan, OrderType::DESCENDING>(
    fun, ArgMinMaxNullHandling::HANDLE_ARG_NULL);
  return fun;
}

AggregateFunctionSet ArgMinNullsLastFun::GetFunctions() {
  AggregateFunctionSet fun;
  AddArgMinMaxFunctions<LessThan, OrderType::ASCENDING>(
    fun, ArgMinMaxNullHandling::HANDLE_ANY_NULL);
  AddArgMinMaxNFunction<ArgMinMaxNullHandling::HANDLE_ANY_NULL, true, LessThan>(
    fun);
  return fun;
}

AggregateFunctionSet ArgMaxNullsLastFun::GetFunctions() {
  AggregateFunctionSet fun;
  AddArgMinMaxFunctions<GreaterThan, OrderType::DESCENDING>(
    fun, ArgMinMaxNullHandling::HANDLE_ANY_NULL);
  AddArgMinMaxNFunction<ArgMinMaxNullHandling::HANDLE_ANY_NULL, false,
                        GreaterThan>(fun);
  return fun;
}

}  // namespace duckdb
