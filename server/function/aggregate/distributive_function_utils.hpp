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

#pragma once

#include <type_traits>

#include "server/function/aggregate_state.hpp"
#include "server/function/aggregate_state_layout.hpp"
#include "server/function/set.hpp"

namespace duckdb {

struct ClusteredStateCopy {
  template<typename STATE>
  struct ClusteredLocalState {
    using Type = STATE;
  };

  template<typename STATE>
  static void InitializeClusteredLocal(STATE& local, const STATE& state) {
    local = state;
  }

  template<typename STATE>
  static void FlushClusteredLocal(STATE& state, const STATE& local, bool) {
    state = local;
  }
};

template<typename T>
struct ReduceState {
  //! The value is exported with the aggregate's return type (e.g. DATE or UUID
  //! instead of the physical type)
  using STATE_TYPE = OptionalStateType<StateTypedValue<T, StateReturnType>>;
  T value;
  bool is_set;
};

template<typename REDUCE_OP>
struct ReduceAggregate : public ClusteredStateCopy {
  static constexpr bool PLAIN_STATE = true;

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input) {
    using T = decltype(local.value);
    if constexpr (std::is_same_v<T, bool>) {
      local.value = local.is_set
                      ? REDUCE_OP::template Operation<T>(local.value, input)
                      : input;
      local.is_set = true;
    } else if (!local.is_set) {
      local.value = T(input);
      local.is_set = true;
    } else {
      local.value = REDUCE_OP::template Operation<T>(local.value, T(input));
    }
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    if (count != 0) {
      UpdateClusteredLocal(local, input);
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    UpdateClusteredLocal(state, input);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput&, idx_t count) {
    OP::UpdateClusteredLocal(state, input, count);
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    if (source.is_set) {
      UpdateClusteredLocal(target, source.value);
    }
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData&, idx_t count) {
    if (source.is_set) {
      OP::UpdateClusteredLocal(target, source.value, count);
    }
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = T(state.value);
    }
  }

  static bool IgnoreNull() { return true; }
};

template<auto INIT_VALUE>
struct ConstantInit {
  template<typename T>
  static constexpr T Value() {
    return T(INIT_VALUE);
  }
};

template<typename REDUCE_OP, typename INIT_OP>
struct EmptyValAggregate : public ClusteredStateCopy {
  static constexpr bool PLAIN_STATE = true;

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input) {
    local.is_set = true;
    using value_type = decltype(local.val);
    local.val =
      REDUCE_OP::template Operation<value_type>(local.val, value_type(input));
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    if (count != 0) {
      UpdateClusteredLocal(local, input);
    }
  }

  template<typename STATE>
  static void Initialize(STATE& state) {
    state.val = INIT_OP::template Value<decltype(state.val)>();
    state.is_set = false;
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    using value_type = decltype(target.val);
    target.val =
      REDUCE_OP::template Operation<value_type>(target.val, source.val);
    target.is_set = target.is_set || source.is_set;
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
      return;
    }
    target = state.val;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    UpdateClusteredLocal(state, input);
  }

  static bool IgnoreNull() { return true; }
};

struct CountFunctionBase {
  static AggregateFunction GetFunction();
};

struct MinFunction {
  static AggregateFunction GetFunction();
};

struct MaxFunction {
  static AggregateFunction GetFunction();
};

}  // namespace duckdb
