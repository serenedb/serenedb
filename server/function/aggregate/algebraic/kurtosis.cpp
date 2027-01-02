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

struct KurtosisState {
  static constexpr const char* STATE_NAMES[] = {
    "n", "shift", "sum", "sum_sqr", "sum_cub", "sum_four"};
  using STATE_TYPE =
    StructStateType<idx_t, double, double, double, double, double>;

  idx_t n;
  double shift;
  double sum;
  double sum_sqr;
  double sum_cub;
  double sum_four;
};

template<bool BIAS_CORRECTION>
struct KurtosisOperation : PowerSumOperation {
  template<typename TARGET_TYPE, typename STATE>
  static void Finalize(STATE& state, TARGET_TYPE& target,
                       AggregateFinalizeData& finalize_data) {
    auto n = (double)state.n;
    if (n <= (BIAS_CORRECTION ? 3 : 1)) {
      finalize_data.ReturnNull();
      return;
    }
    double temp = 1 / n;
    //! This is necessary due to linux 32 bits
    long double temp_aux = 1 / n;
    if (state.sum_sqr - state.sum * state.sum * temp == 0 ||
        state.sum_sqr - state.sum * state.sum * temp_aux == 0) {
      finalize_data.ReturnNull();
      return;
    }
    double m4 =
      temp * (state.sum_four - 4 * state.sum_cub * state.sum * temp +
              6 * state.sum_sqr * state.sum * state.sum * temp * temp -
              3 * pow(state.sum, 4) * pow(temp, 3));

    double m2 = temp * (state.sum_sqr - state.sum * state.sum * temp);
    if (m2 <= 0) {  // m2 shouldn't be below 0 but floating points are weird
      finalize_data.ReturnNull();
      return;
    }
    if constexpr (BIAS_CORRECTION) {
      target = (n - 1) * ((n + 1) * m4 / (m2 * m2) - 3 * (n - 1)) /
               ((n - 2) * (n - 3));
    } else {
      target = m4 / (m2 * m2) - 3;
    }
    if (!std::isfinite(target)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Kurtosis is out of range!"));
    }
  }
};

template<bool BIAS_CORRECTION>
AggregateFunction MakeKurtosis() {
  auto result =
    AggregateFunction::UnaryAggregate<KurtosisState, double, double,
                                      KurtosisOperation<BIAS_CORRECTION>>(
      LogicalType::DOUBLE, LogicalType::DOUBLE, "x");
  result.SetFallible();
  return result;
}

}  // namespace

AggregateFunction KurtosisFun::GetFunction() { return MakeKurtosis<true>(); }

AggregateFunction KurtosisPopFun::GetFunction() {
  return MakeKurtosis<false>();
}

}  // namespace duckdb
