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
struct CorrOperation : public PairAggregate<CorrOperation> {
  static PairMoments Moments(const CorrState& state) {
    auto moments = CovarOperation::Moments(state.cov_pop);
    moments.squares_x = state.dev_pop_x.dsquared;
    moments.squares_y = state.dev_pop_y.dsquared;
    return moments;
  }

  static void SetMoments(CorrState& state, const PairMoments& moments) {
    CovarOperation::SetMoments(state.cov_pop, moments);
    state.dev_pop_x = {moments.count, moments.mean_x, moments.squares_x};
    state.dev_pop_y = {moments.count, moments.mean_y, moments.squares_y};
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
};

}  // namespace duckdb
