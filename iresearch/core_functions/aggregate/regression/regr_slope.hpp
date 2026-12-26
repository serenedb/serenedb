////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

// REGR_SLOPE(y, x)
// Returns the slope of the linear regression line for non-null pairs in a
// group. It is computed for non-null pairs using the following formula:
// COVAR_POP(x,y) / VAR_POP(x)

//! Input : Any numeric type
//! Output : Double

#include "iresearch/core_functions/aggregate/algebraic/covar.hpp"
#include "iresearch/core_functions/aggregate/algebraic/stddev.hpp"

namespace duckdb {

struct RegrSlopeState {
  static constexpr const char* STATE_NAMES[] = {"cov_pop", "var_pop"};
  using STATE_TYPE = StructStateType<CovarState, StddevState>;

  CovarState cov_pop;
  StddevState var_pop;
};

struct RegrSlopeOperation {
  static constexpr bool PLAIN_STATE = true;

  template<typename A_TYPE, typename B_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const A_TYPE& y, const B_TYPE& x,
                        AggregateBinaryInput& idata) {
    CovarOperation::Operation<A_TYPE, B_TYPE, CovarState, OP>(state.cov_pop, y,
                                                              x, idata);
    STDDevBaseOperation::Execute<A_TYPE, StddevState>(state.var_pop, x);
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input_data) {
    CovarOperation::Combine<CovarState, OP>(source.cov_pop, target.cov_pop,
                                            aggr_input_data);
    STDDevBaseOperation::Combine<StddevState, OP>(
      source.var_pop, target.var_pop, aggr_input_data);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.cov_pop.count == 0 || state.var_pop.dsquared == 0) {
      finalize_data.ReturnNull();
      return;
    }
    auto cov = state.cov_pop.co_moment / state.cov_pop.count;
    target = cov / (state.var_pop.dsquared / state.var_pop.count);
  }

  static bool IgnoreNull() { return true; }
};

}  // namespace duckdb
