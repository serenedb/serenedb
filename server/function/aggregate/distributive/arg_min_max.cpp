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

#include <type_traits>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/operations/ordered_value.hpp"
#include "server/function/aggregate/arena_value.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/minmax_n_helpers.hpp"
#include "server/function/aggregate/value_access.hpp"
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

//! The buffer of a string is kept here - it is not part of the exported state.
template<>
struct ArgMinMaxValueAssign<string_t> {
  ArenaString buffer;

  void Assign(string_t& target, const string_t& new_value,
              AggregateInputData& aggregate_input_data) {
    target = aggregate_input_data.borrow_strings
               ? new_value
               : buffer.Keep(aggregate_input_data.allocator, new_value);
  }
};

//! The aggregate state of arg_min/arg_max is nullable on two levels: the state
//! itself is NULL when no row has been recorded yet (is_set, the outer
//! optional), while the recorded "arg" and "by" values can themselves be NULL
//! (the inner optionals). Valid exported states are e.g. NULL, {'arg': NULL,
//! 'by': 42} and {'arg': 1, 'by': 42}.
template<typename A, typename B>
struct ArgMinMaxState {
  using ARG_TYPE = A;
  using BY_TYPE = B;

  static constexpr bool ARG_IS_SORT_KEY = false;
  static constexpr bool BY_IS_SORT_KEY = false;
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

  void AssignArg(const A& input, AggregateInputData& aggregate_input_data) {
    arg_assign.Assign(arg, input, aggregate_input_data);
  }
  void AssignBy(const B& input, AggregateInputData& aggregate_input_data) {
    value_assign.Assign(value, input, aggregate_input_data);
  }
};

//! State for the vector arg_min/arg_max variants: the argument is stored as a
//! binary sort key, while the "by" value is typed - exported with the return
//! type and the second argument type of the bound function respectively.
template<OrderType ORDER, typename B>
struct ArgMinMaxVectorState : ArgMinMaxState<string_t, B> {
  static constexpr bool ARG_IS_SORT_KEY = true;
  static constexpr OrderModifiers MODIFIERS{ORDER, OrderByNullType::NULLS_LAST};
  using STATE_TYPE = OptionalStateType<
    StructStateType<OptionalStateType<StateSortKey<StateReturnType, ORDER>>,
                    OptionalStateType<StateTypedValue<B, StateInputType<1>>>>>;
};

//! State for the generic arg_min/arg_max variants: both the argument and the
//! "by" value are stored as binary sort keys.
template<OrderType ORDER>
struct ArgMinMaxSortKeyState : ArgMinMaxVectorState<ORDER, string_t> {
  static constexpr bool BY_IS_SORT_KEY = true;
  using STATE_TYPE = OptionalStateType<StructStateType<
    OptionalStateType<StateSortKey<StateReturnType, ORDER>>,
    OptionalStateType<StateOrderKey<StateInputType<1>, ORDER>>>>;
};

struct OrderLess {
  static bool Operation(const string_t& left, const string_t& right) {
    return left.AsView().substr(0, OrderedValue::OrderSize(left)) <
           right.AsView().substr(0, OrderedValue::OrderSize(right));
  }
};

template<typename COMPARATOR>
struct ArgMinMaxBase {
  static constexpr bool PLAIN_STATE = true;

  static bool IgnoreNull() { return false; }

  static ArgMinMaxNullHandling NullHandling(const AggregateInputData& input) {
    D_ASSERT(input.bind_data);
    return downCast<ArgMinMaxFunctionData>(*input.bind_data).null_handling;
  }

  template<typename COMPARE = COMPARATOR, typename STATE>
  IRS_FORCE_INLINE static bool Wins(const STATE& state,
                                    const STATE::BY_TYPE& by, bool by_valid,
                                    const AggregateInputData& input) {
    return by_valid
             ? !state.value_is_valid || COMPARE::Operation(by, state.value)
             : !state.is_set &&
                 NullHandling(input) == ArgMinMaxNullHandling::HANDLE_ANY_NULL;
  }

  template<typename STATE>
  IRS_FORCE_INLINE static bool Record(STATE& state, const STATE::BY_TYPE& by,
                                      bool by_valid, bool arg_valid,
                                      AggregateInputData& input) {
    if (!arg_valid &&
        NullHandling(input) == ArgMinMaxNullHandling::IGNORE_ANY_NULL) {
      return false;
    }
    state.is_set = true;
    state.arg_is_valid = arg_valid;
    state.value_is_valid = by_valid;
    if (by_valid) {
      state.AssignBy(by, input);
    }
    return arg_valid;
  }

  template<typename A_TYPE, typename B_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const A_TYPE& x, const B_TYPE& y,
                        AggregateBinaryInput& binary) {
    const bool by_valid = binary.right_mask.RowIsValid(binary.ridx);
    if (Wins(state, y, by_valid, binary.input) &&
        Record(state, y, by_valid, binary.left_mask.RowIsValid(binary.lidx),
               binary.input)) {
      state.AssignArg(x, binary.input);
    }
  }

  template<typename STATE>
  static void Update(Vector inputs[], AggregateInputData& input, idx_t,
                     Vector& state_vector, idx_t count) {
    if constexpr (STATE::BY_IS_SORT_KEY) {
      Vector keys(LogicalType::BLOB);
      auto& by = inputs[1];
      const auto size = by.size();
      const bool preserve =
        OrderedValue::EncodeOrder(by, size, STATE::MODIFIERS, keys);
      CreateSortKeyHelpers::CopyValidity(by, size, keys);
      if (preserve) {
        return UpdateRows<STATE, OrderLess>(inputs[0], keys, input,
                                            state_vector, count);
      }
      UpdateRows<STATE>(inputs[0], keys, input, state_vector, count);
    } else {
      UpdateRows<STATE>(inputs[0], inputs[1], input, state_vector, count);
    }
  }

  template<typename STATE, typename COMPARE = COMPARATOR>
  static void UpdateRows(Vector& arg, Vector& by, AggregateInputData& input,
                         Vector& state_vector, idx_t count) {
    using ARG_TYPE = STATE::ARG_TYPE;
    constexpr bool KEEPS_BYTES = std::is_same_v<ARG_TYPE, string_t>;
    UnifiedVectorFormat arg_format, by_format, state_format;
    arg.ToUnifiedFormat(arg_format);
    by.ToUnifiedFormat(by_format);
    state_vector.ToUnifiedFormat(state_format);
    const ARG_TYPE* args = nullptr;
    if constexpr (!STATE::ARG_IS_SORT_KEY) {
      args = UnifiedVectorFormat::GetData<ARG_TYPE>(arg_format);
    }
    const auto* bys =
      UnifiedVectorFormat::GetData<typename STATE::BY_TYPE>(by_format);
    const auto* states = UnifiedVectorFormat::GetData<STATE*>(state_format);

    sel_t rows[STANDARD_VECTOR_SIZE];
    idx_t taken = 0;
    irs::Resolve(
      arg_format.validity.CanHaveNull() || by_format.validity.CanHaveNull(),
      [&]<bool NULLS> {
        const STATE* last = nullptr;
        for (idx_t i = 0; i < count; ++i) {
          auto& state = *states[state_format.sel->get_index(i)];
          const auto by_row = by_format.sel->get_index(i);
          const bool by_valid = !NULLS || by_format.validity.RowIsValid(by_row);
          if (!Wins<COMPARE>(state, bys[by_row], by_valid, input)) {
            continue;
          }
          const auto arg_row = arg_format.sel->get_index(i);
          if (!Record(state, bys[by_row], by_valid,
                      !NULLS || arg_format.validity.RowIsValid(arg_row),
                      input)) {
            continue;
          }
          if constexpr (KEEPS_BYTES) {
            // micro-adaptivity: it is common we overwrite the same state
            // repeatedly e.g. when running arg_max(val, ts) and ts is sorted in
            // ascending order this check essentially says: "if we are
            // overriding the same state as the last row, the last write was
            // pointless" hence we skip the last write altogether
            taken -= &state == last;
            rows[taken++] = static_cast<sel_t>(i);
            last = &state;
          } else {
            state.AssignArg(args[arg_row], input);
          }
        }
      });
    if (taken == 0) {
      return;
    }
    if constexpr (STATE::ARG_IS_SORT_KEY) {
      const SelectionVector sel(rows, taken);
      Vector sliced(arg, sel, taken);
      Vector keys(LogicalType::BLOB);
      OrderedValue::Encode(sliced, taken, STATE::MODIFIERS, keys);
      const auto* data = FlatVector::GetData<string_t>(keys);
      for (idx_t i = 0; i < taken; ++i) {
        states[state_format.sel->get_index(rows[i])]->AssignArg(data[i], input);
      }
    } else if constexpr (KEEPS_BYTES) {
      for (idx_t i = 0; i < taken; ++i) {
        states[state_format.sel->get_index(rows[i])]->AssignArg(
          args[arg_format.sel->get_index(rows[i])], input);
      }
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input) {
    if (source.is_set &&
        Wins(target, source.value, source.value_is_valid, input) &&
        Record(target, source.value, source.value_is_valid, source.arg_is_valid,
               input)) {
      target.AssignArg(source.arg, input);
    }
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.arg_is_valid) {
      finalize_data.ReturnNull();
    } else {
      target = KeepIn(finalize_data.result, state.arg);
    }
  }

  template<typename STATE>
  static void Finalize(STATE& state, AggregateFinalizeData& finalize_data) {
    if (!state.arg_is_valid) {
      finalize_data.ReturnNull();
    } else {
      OrderedValue::Decode(state.arg, finalize_data.result,
                           finalize_data.result_idx, STATE::MODIFIERS);
    }
  }
};

const std::vector<LogicalType>& ArgMinMaxByLogicalTypes() {
  static const std::vector<LogicalType> types = {
    LogicalType::INTEGER,   LogicalType::BIGINT,       LogicalType::HUGEINT,
    LogicalType::DOUBLE,    LogicalType::VARCHAR,      LogicalType::DATE,
    LogicalType::TIMESTAMP, LogicalType::TIMESTAMP_TZ, LogicalType::BLOB};
  return types;
}

using ArgMinMaxByTypes =
  PhysicalTypeAxis<int32_t, int64_t, hugeint_t, double, string_t>;
using ArgMinMaxArgTypes = PhysicalTypeAxis<int32_t, int64_t, double, string_t>;

template<bool MIN, ArgMinMaxNullHandling NULL_HANDLING>
struct ArgMinMaxOverloads {
  using COMPARATOR = std::conditional_t<MIN, LessThan, GreaterThan>;
  static constexpr auto ORDER =
    MIN ? OrderType::ASCENDING : OrderType::DESCENDING;

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();
    ExpressionBinder::PushCollation(input.GetClientContext(), arguments[1],
                                    arguments[1]->GetReturnType());
    auto& types = function.GetArguments();
    for (size_t i = 0; i < 2; ++i) {
      const auto& given = arguments[i]->GetReturnType();
      if (given.id() != LogicalTypeId::SQLNULL || !types[i].IsComplete()) {
        types[i] = given;
      }
    }
    function.SetReturnType(types[0]);
    return std::make_unique<ArgMinMaxFunctionData>(NULL_HANDLING);
  }

  static std::unique_ptr<FunctionData> BindAnyType(
    BindAggregateFunctionInput& input) {
    const auto type = input.GetArguments()[0]->GetReturnType();
    if (type.id() == LogicalTypeId::DECIMAL) {
      auto& function = input.GetBoundFunction();
      const auto by_type = function.GetArguments()[1];
      auto name = function.GetName();
      function.ReplaceImplementation(irs::Resolve<DecimalTypes>(
        type.InternalType(),
        [&]<typename T> { return Typed<T>(type, by_type); }));
      function.SetName(std::move(name));
    }
    return Bind(input);
  }

  template<typename STATE, typename OP>
  static AggregateFunction Make(const LogicalType& type,
                                const LogicalType& by_type,
                                aggregate_finalize_t finalize) {
    AggregateFunction function(
      {}, type, AggregateFunction::StateSize<STATE>,
      AggregateFunction::StateInitialize<STATE, OP>, OP::template Update<STATE>,
      AggregateFunction::StateCombine<STATE, OP>, finalize, nullptr, Bind);
    function.GetSignature()
      .AddParameter("arg", type)
      .AddParameter("val", by_type);
    AggregateFunction::WireStructStateType<STATE>(function);
    function.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
    return function;
  }

  template<typename A>
  static AggregateFunction Typed(const LogicalType& type,
                                 const LogicalType& by_type) {
    return irs::Resolve<ArgMinMaxByTypes>(
      by_type.InternalType(), [&]<typename B> {
        using STATE = ArgMinMaxState<A, B>;
        using OP = ArgMinMaxBase<COMPARATOR>;
        auto function = Make<STATE, OP>(
          type, by_type, AggregateFunction::StateFinalize<STATE, A, OP>);
        AggregateFunction::WireFrameKernels<
          AggregateBinaryFrameReader<STATE, A, B, OP>, STATE, A, OP>(function);
        return function;
      });
  }

  template<typename STATE, typename OP>
  static AggregateFunction SortKeyed(const LogicalType& by_type) {
    return Make<STATE, OP>(LogicalType::ANY, by_type,
                           AggregateFunction::StateVoidFinalize<STATE, OP>);
  }

  static void Add(AggregateFunctionSet& set) {
    for (const LogicalType type :
         {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::DOUBLE,
          LogicalType::VARCHAR, LogicalType::DATE, LogicalType::TIMESTAMP,
          LogicalType::TIMESTAMP_TZ, LogicalType::BLOB}) {
      irs::Resolve<ArgMinMaxArgTypes>(type.InternalType(), [&]<typename T> {
        for (const auto& by_type : ArgMinMaxByLogicalTypes()) {
          set.AddFunction(Typed<T>(type, by_type));
        }
      });
    }
    for (const auto& by_type : ArgMinMaxByLogicalTypes()) {
      irs::Resolve<ArgMinMaxByTypes>(by_type.InternalType(), [&]<typename B> {
        auto function =
          SortKeyed<ArgMinMaxVectorState<ORDER, B>, ArgMinMaxBase<COMPARATOR>>(
            by_type);
        function.SetBindCallback(BindAnyType);
        set.AddFunction(std::move(function));
      });
    }
    // we always use LessThan when using sort keys because the ORDER takes care
    // of selecting the lowest or highest
    using STATE = ArgMinMaxSortKeyState<ORDER>;
    auto function = SortKeyed<STATE, ArgMinMaxBase<LessThan>>(LogicalType::ANY);
    function.SetStateCombineCallback([](Vector& source, Vector& target,
                                        AggregateInputData& input,
                                        idx_t count) {
      irs::Resolve(
        OrderedValue::NeedsPayload(input.function.GetArguments()[1]),
        [&]<bool PAYLOAD> {
          using Compare = std::conditional_t<PAYLOAD, OrderLess, LessThan>;
          AggregateFunction::StateCombine<STATE, ArgMinMaxBase<Compare>>(
            source, target, input, count);
        });
    });
    set.AddFunction(std::move(function));
  }
};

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
  using KEY = STATE::ARG_TYPE::TYPE;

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
    STATE::ARG_TYPE::PrepareData(inputs[1], key_extra_state, keys,
                                 bind_data.nulls_last);
    inputs[2].ToUnifiedFormat(counts);
  }

  void Insert(STATE& state, const idx_t row) {
    const auto key_idx = keys.sel->get_index(row);
    const auto val_idx = vals.sel->get_index(row);
    if (skips_nulls && (!keys.validity.RowIsValid(key_idx) ||
                        !vals.validity.RowIsValid(val_idx))) {
      return;
    }
    if (!state.best.IsInitialized()) {
      MinMaxNOperation::InitializeState(state, counts, row, "arg_min/arg_max");
    }
    const auto key = STATE::ARG_TYPE::Create(keys, key_idx);
    if (!state.best.Rejects(key)) {
      state.best.Insert(allocator, key, STATE::VAL_TYPE::Create(vals, val_idx));
    }
  }

  ArenaAllocator& allocator;
  bool skips_nulls;
  STATE::VAL_TYPE::EXTRA_STATE val_extra_state =
    STATE::VAL_TYPE::CreateExtraState();
  STATE::ARG_TYPE::EXTRA_STATE key_extra_state =
    STATE::ARG_TYPE::CreateExtraState();
  UnifiedVectorFormat vals;
  UnifiedVectorFormat keys;
  UnifiedVectorFormat counts;
};

//------------------------------------------------------------------------------
// Bind
//------------------------------------------------------------------------------
struct ArgMinMaxNoNulls {
  template<typename T>
  using Fixed = PlainValue<T>;
  using StringValue = PlainValue<string_t>;
  using StringKey = PlainValue<string_t>;
  using WidenedKey = MinMaxWidenedValue;
};

template<bool NULLS_LAST>
struct ArgMinMaxNulls {
  template<typename T>
  using Fixed = MinMaxFixedValueOrNull<T, NULLS_LAST>;
  using StringValue = SortKeyValue;
  using StringKey = MinMaxSortKey;
  using WidenedKey = MinMaxWidenedValueOrNull<NULLS_LAST>;
};

template<typename NULLS, typename VAL_TYPE, typename COMPARATOR>
void SpecializeArgMinMaxNFunction(PhysicalType arg_type,
                                  BoundAggregateFunction& function) {
  const auto specialize = [&]<typename ARG_TYPE> {
    using STATE = ArgMinMaxNState<VAL_TYPE, ARG_TYPE, COMPARATOR>;
    MinMaxNOperation::SetCallbacks<STATE, ArgMinMaxNRows<STATE>>(function);
  };
  irs::ResolveOr<PhysicalTypeAxis<int32_t, int64_t, float, double, hugeint_t,
                                  uhugeint_t, interval_t, string_t>>(
    arg_type,
    [&]<typename T> {
      if constexpr (std::is_same_v<T, string_t>) {
        specialize.template operator()<typename NULLS::StringKey>();
      } else {
        specialize.template operator()<typename NULLS::template Fixed<T>>();
      }
    },
    [&] {
      if (MinMaxWidenedValue::Types::Contains(arg_type)) {
        specialize.template operator()<typename NULLS::WidenedKey>();
      } else {
        specialize.template operator()<MinMaxSortKey>();
      }
    });
}

template<typename NULLS, typename COMPARATOR>
void SpecializeArgMinMaxNFunction(PhysicalType val_type, PhysicalType arg_type,
                                  BoundAggregateFunction& function) {
  irs::ResolveOr<PhysicalTypeAxis<int32_t, int64_t, float, double, string_t>>(
    val_type,
    [&]<typename T> {
      if constexpr (std::is_same_v<T, string_t>) {
        SpecializeArgMinMaxNFunction<NULLS, typename NULLS::StringValue,
                                     COMPARATOR>(arg_type, function);
      } else {
        SpecializeArgMinMaxNFunction<NULLS, typename NULLS::template Fixed<T>,
                                     COMPARATOR>(arg_type, function);
      }
    },
    [&] {
      SpecializeArgMinMaxNFunction<NULLS, MinMaxValue, COMPARATOR>(arg_type,
                                                                   function);
    });
}

template<ArgMinMaxNullHandling NULL_HANDLING, bool NULLS_LAST,
         typename COMPARATOR>
std::unique_ptr<FunctionData> ArgMinMaxNBind(
  BindAggregateFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  input.RequireKnownTypes();
  ExpressionBinder::PushCollation(context, arguments[1],
                                  arguments[1]->GetReturnType());

  const auto val_type = arguments[0]->GetReturnType().InternalType();
  const auto arg_type = arguments[1]->GetReturnType().InternalType();
  function.SetReturnType(LogicalType::LIST(arguments[0]->GetReturnType()));

  // Specialize the function based on the input types
  auto function_data =
    std::make_unique<ArgMinMaxFunctionData>(NULL_HANDLING, NULLS_LAST);
  using NULLS =
    std::conditional_t<NULL_HANDLING == ArgMinMaxNullHandling::IGNORE_ANY_NULL,
                       ArgMinMaxNoNulls, ArgMinMaxNulls<NULLS_LAST>>;
  SpecializeArgMinMaxNFunction<NULLS, COMPARATOR>(val_type, arg_type, function);

  return std::unique_ptr<FunctionData>(std::move(function_data));
}

template<bool MIN, ArgMinMaxNullHandling NULL_HANDLING>
AggregateFunctionSet ArgMinMaxFunctions() {
  AggregateFunctionSet set;
  using OVERLOADS = ArgMinMaxOverloads<MIN, NULL_HANDLING>;
  OVERLOADS::Add(set);
  if constexpr (NULL_HANDLING != ArgMinMaxNullHandling::HANDLE_ARG_NULL) {
    AggregateFunction function(
      {}, LogicalType::LIST(LogicalType::ANY), nullptr, nullptr, nullptr,
      nullptr, nullptr, nullptr,
      ArgMinMaxNBind<NULL_HANDLING, MIN, typename OVERLOADS::COMPARATOR>);
    function.GetSignature()
      .AddParameter("arg", LogicalTypeId::ANY)
      .AddParameter("val", LogicalTypeId::ANY)
      .AddParameter("n", LogicalType::BIGINT);
    set.AddFunction(function);
  }
  return set;
}

}  // namespace

AggregateFunctionSet ArgMinFun::GetFunctions() {
  return ArgMinMaxFunctions<true, ArgMinMaxNullHandling::IGNORE_ANY_NULL>();
}

AggregateFunctionSet ArgMaxFun::GetFunctions() {
  return ArgMinMaxFunctions<false, ArgMinMaxNullHandling::IGNORE_ANY_NULL>();
}

AggregateFunctionSet ArgMinNullFun::GetFunctions() {
  return ArgMinMaxFunctions<true, ArgMinMaxNullHandling::HANDLE_ARG_NULL>();
}

AggregateFunctionSet ArgMaxNullFun::GetFunctions() {
  return ArgMinMaxFunctions<false, ArgMinMaxNullHandling::HANDLE_ARG_NULL>();
}

AggregateFunctionSet ArgMinNullsLastFun::GetFunctions() {
  auto fun = ArgMinMaxFunctions<true, ArgMinMaxNullHandling::HANDLE_ANY_NULL>();
  fun.ApplyToFunctions(
    [](AggregateFunction& function) { function.SetKeepsNullRows(true); });
  return fun;
}

AggregateFunctionSet ArgMaxNullsLastFun::GetFunctions() {
  auto fun =
    ArgMinMaxFunctions<false, ArgMinMaxNullHandling::HANDLE_ANY_NULL>();
  fun.ApplyToFunctions(
    [](AggregateFunction& function) { function.SetKeepsNullRows(true); });
  return fun;
}

}  // namespace duckdb
