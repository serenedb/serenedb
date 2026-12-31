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

#include "iresearch/vector/validity_range.hpp"
#include "server/function/set.hpp"

namespace duckdb {

struct ClusteredStateCopy {
  template<typename INPUT_TYPE, typename STATE, typename OP, typename ROWS>
  static void ClusteredOp(STATE& state, const INPUT_TYPE* values,
                          AggregateUnaryInput& input, const ROWS& rows) {
    if (rows.count < ClusteredAggr::RUNLENGTH_THRESHOLD) {
      rows.VisitValid(0, [&](idx_t row) {
        OP::template Operation<INPUT_TYPE, STATE, OP>(state, values[row],
                                                      input);
      });
      return;
    }
    idx_t first = 0;
    while (first < rows.count && !rows.IsValid(rows[first])) {
      ++first;
    }
    if (first == rows.count) {
      return;
    }
    STATE local = state;
    const auto update = [&](const INPUT_TYPE& value) IRS_FORCE_INLINE {
      OP::template Operation<INPUT_TYPE, STATE, OP>(local, value, input);
    };
    update(values[rows[first]]);
    if constexpr (ROWS::CONSECUTIVE && ROWS::CAN_HAVE_NULL &&
                  requires { OP::InsteadOfNull(values[first]); }) {
      const INPUT_TYPE filler = OP::InsteadOfNull(values[rows[first]]);
      rows.VisitWithNulls(first + 1,
                          [&](idx_t row, bool is_valid) IRS_FORCE_INLINE {
                            update(ValueOr(values[row], is_valid, filler));
                          });
    } else {
      rows.VisitValid(first + 1,
                      [&](idx_t row) IRS_FORCE_INLINE { update(values[row]); });
    }
    state = local;
  }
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
    state.is_set = true;
    using value_type = decltype(state.val);
    state.val =
      REDUCE_OP::template Operation<value_type>(state.val, value_type(input));
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    for (idx_t i = 0; i < count; i++) {
      Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
    }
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
