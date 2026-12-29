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

#include <algorithm>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/aggregate/algebraic/functions.hpp"
#include "server/function/aggregate/sum_helpers.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {
namespace {

struct SkewState {
  static constexpr const char* STATE_NAMES[] = {"n", "shift", "sum", "sum_sqr",
                                                "sum_cub"};
  using STATE_TYPE = StructStateType<idx_t, double, double, double, double>;

  idx_t n;
  double shift;
  double sum;
  double sum_sqr;
  double sum_cub;
};

struct SkewnessOperation {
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
                        AggregateUnaryInput& unary_input) {
    if (state.n == 0) {
      state.shift = static_cast<double>(input);
    }
    state.n++;
    const double value = static_cast<double>(input) - state.shift;
    state.sum += value;
    const double square = value * value;
    state.sum_sqr += square;
    state.sum_cub += square * value;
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
    target.sum_cub += source.sum_cub + 3 * d * source.sum_sqr +
                      3 * d2 * source.sum + n * d2 * d;
    target.sum_sqr += source.sum_sqr + 2 * d * source.sum + n * d2;
    target.sum += source.sum + n * d;
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData& input, idx_t count) {
    const STATE repeated{
      .n = RepeatedStateValue::Multiply(source.n, count),
      .shift = source.shift,
      .sum = RepeatedStateValue::Multiply(source.sum, count),
      .sum_sqr = RepeatedStateValue::Multiply(source.sum_sqr, count),
      .sum_cub = RepeatedStateValue::Multiply(source.sum_cub, count),
    };
    Combine<STATE, OP>(repeated, target, input);
    CheckCombinedCount(repeated.n, target.n);
  }

  template<typename TARGET_TYPE, typename STATE>
  static void Finalize(STATE& state, TARGET_TYPE& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.n <= 2) {
      finalize_data.ReturnNull();
      return;
    }
    double n = state.n;
    double temp = 1 / n;
    double raw_m2 = state.sum_sqr - state.sum * state.sum * temp;
    if (raw_m2 == 0) {
      finalize_data.ReturnNull();
      return;
    }
    double variance = temp * raw_m2;
    if (variance <= 0) {
      finalize_data.ReturnNull();
      return;
    }
    auto p = std::pow(variance, 3);
    double div = std::sqrt(p);
    double temp1 = std::sqrt(n * (n - 1)) / (n - 2);
    target = temp1 * temp *
             (state.sum_cub - 3 * state.sum_sqr * state.sum * temp +
              2 * pow(state.sum, 3) * temp * temp) /
             div;
    if (!std::isfinite(target)) {
      throw OutOfRangeException("SKEW is out of range!");
    }
  }

  static bool IgnoreNull() { return true; }
};

}  // namespace

AggregateFunction SkewnessFun::GetFunction() {
  auto fun = AggregateFunction::UnaryAggregate<SkewState, double, double,
                                               SkewnessOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("x");
  return fun;
}

}  // namespace duckdb
