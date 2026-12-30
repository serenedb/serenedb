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

#include "iresearch/utils/typedefs.hpp"
#include "server/function/aggregate/sum_helpers.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

struct PowerSumOperation {
  static constexpr bool PLAIN_STATE = true;

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    for (idx_t i = 0; i < count; i++) {
      Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    if (state.n == 0) {
      state.shift = static_cast<double>(input);
    }
    state.n++;
    const double value = static_cast<double>(input) - state.shift;
    state.sum += value;
    const double square = value * value;
    state.sum_sqr += square;
    state.sum_cub += square * value;
    if constexpr (requires { state.sum_four; }) {
      state.sum_four += square * square;
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    if (source.n == 0) {
      return;
    }
    if (target.n == 0) {
      target = source;
      return;
    }
    const double n = static_cast<double>(source.n);
    const double d = source.shift - target.shift;
    const double d2 = d * d;
    target.n += source.n;
    if constexpr (requires { target.sum_four; }) {
      target.sum_four += source.sum_four + 4 * d * source.sum_cub +
                         6 * d2 * source.sum_sqr + 4 * d2 * d * source.sum +
                         n * d2 * d2;
    }
    target.sum_cub += source.sum_cub + 3 * d * source.sum_sqr +
                      3 * d2 * source.sum + n * d2 * d;
    target.sum_sqr += source.sum_sqr + 2 * d * source.sum + n * d2;
    target.sum += source.sum + n * d;
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData& input, idx_t count) {
    STATE repeated = source;
    repeated.n = RepeatedStateValue::Multiply(source.n, count);
    repeated.sum = RepeatedStateValue::Multiply(source.sum, count);
    repeated.sum_sqr = RepeatedStateValue::Multiply(source.sum_sqr, count);
    repeated.sum_cub = RepeatedStateValue::Multiply(source.sum_cub, count);
    if constexpr (requires { repeated.sum_four; }) {
      repeated.sum_four = RepeatedStateValue::Multiply(source.sum_four, count);
    }
    Combine<STATE, OP>(repeated, target, input);
    CheckCombinedCount(repeated.n, target.n);
  }

  static bool IgnoreNull() { return true; }
};

}  // namespace duckdb
