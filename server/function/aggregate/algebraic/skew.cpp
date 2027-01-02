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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/aggregate/algebraic/functions.hpp"
#include "server/function/aggregate/algebraic/power_sums.hpp"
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

struct SkewnessOperation : PowerSumOperation {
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("SKEW is out of range!"));
    }
  }
};

}  // namespace

AggregateFunction SkewnessFun::GetFunction() {
  return AggregateFunction::UnaryAggregate<SkewState, double, double,
                                           SkewnessOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, "x");
}

}  // namespace duckdb
