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

#include "iresearch/core_functions/aggregate/algebraic/covar.hpp"
#include "iresearch/core_functions/aggregate/algebraic/stddev.hpp"
#include "iresearch/function/aggregate_function.hpp"

namespace duckdb {

struct CorrState {
  static constexpr const char* STATE_NAMES[] = {"cov_pop", "dev_pop_x",
                                                "dev_pop_y"};
  using STATE_TYPE = StructStateType<CovarState, StddevState, StddevState>;

  CovarState cov_pop;
  StddevState dev_pop_x;
  StddevState dev_pop_y;
};

// Returns the correlation coefficient for non-null pairs in a group.
// CORR(y, x) = COVAR_POP(y, x) / (STDDEV_POP(x) * STDDEV_POP(y))
struct CorrOperation {
  static constexpr bool PLAIN_STATE = true;

  template<typename A_TYPE, typename B_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const A_TYPE& y, const B_TYPE& x,
                        AggregateBinaryInput& idata) {
    CovarOperation::Operation<A_TYPE, B_TYPE, CovarState, OP>(state.cov_pop, y,
                                                              x, idata);
    STDDevBaseOperation::Execute<A_TYPE, StddevState>(state.dev_pop_x, x);
    STDDevBaseOperation::Execute<B_TYPE, StddevState>(state.dev_pop_y, y);
  }

  template<typename A_TYPE, typename B_TYPE, typename STATE>
  static void BatchUpdate(STATE& state, const A_TYPE* y, const B_TYPE* x,
                          const SelectionVector& ysel,
                          const SelectionVector& xsel,
                          const ValidityMask& yvalidity,
                          const ValidityMask& xvalidity, idx_t count,
                          AggregateInputData& aggr_input_data) {
    BatchMoments moments;
    moments.Compute(y, x, ysel, xsel, yvalidity, xvalidity, count);
    if (moments.count == 0) {
      return;
    }
    STATE chunk;
    chunk.cov_pop.count = moments.count;
    chunk.cov_pop.meanx = moments.mean_b;
    chunk.cov_pop.meany = moments.mean_a;
    chunk.cov_pop.co_moment = moments.co_moment;
    chunk.dev_pop_x.count = moments.count;
    chunk.dev_pop_x.mean = moments.mean_b;
    chunk.dev_pop_x.dsquared = moments.m2_b;
    chunk.dev_pop_y.count = moments.count;
    chunk.dev_pop_y.mean = moments.mean_a;
    chunk.dev_pop_y.dsquared = moments.m2_a;
    Combine<STATE, CorrOperation>(chunk, state, aggr_input_data);
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input_data) {
    CovarOperation::Combine<CovarState, OP>(source.cov_pop, target.cov_pop,
                                            aggr_input_data);
    STDDevBaseOperation::Combine<StddevState, OP>(
      source.dev_pop_x, target.dev_pop_x, aggr_input_data);
    STDDevBaseOperation::Combine<StddevState, OP>(
      source.dev_pop_y, target.dev_pop_y, aggr_input_data);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.cov_pop.count == 0 || state.dev_pop_x.dsquared == 0 ||
        state.dev_pop_y.dsquared == 0) {
      finalize_data.ReturnNull();
      return;
    }
    auto cov = state.cov_pop.co_moment / state.cov_pop.count;
    auto std_x = sqrt(state.dev_pop_x.dsquared / state.dev_pop_x.count);
    auto std_y = sqrt(state.dev_pop_y.dsquared / state.dev_pop_y.count);
    target = cov / (std_x * std_y);
  }

  static bool IgnoreNull() { return true; }
};

}  // namespace duckdb
