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

//! AVG(y)-REGR_SLOPE(y,x)*AVG(x)

#include "iresearch/core_functions/aggregate/algebraic_functions.hpp"
#include "iresearch/core_functions/aggregate/regression/regr_slope.hpp"
#include "iresearch/core_functions/aggregate/regression_functions.hpp"

namespace duckdb {
namespace {

struct RegrInterceptState {
  static constexpr const char* STATE_NAMES[] = {"count", "sum_x", "sum_y",
                                                "slope"};
  using STATE_TYPE = StructStateType<uint64_t, double, double, RegrSlopeState>;

  uint64_t count;
  double sum_x;
  double sum_y;
  RegrSlopeState slope;
};

struct RegrInterceptOperation : public PairAggregate<RegrInterceptOperation> {
  static PairMoments Moments(const RegrInterceptState& state) {
    auto moments = RegrSlopeOperation::Moments(state.slope);
    moments.sum_x = state.sum_x;
    moments.sum_y = state.sum_y;
    return moments;
  }

  static void SetMoments(RegrInterceptState& state,
                         const PairMoments& moments) {
    state.count = moments.count;
    state.sum_x = moments.sum_x;
    state.sum_y = moments.sum_y;
    RegrSlopeOperation::SetMoments(state.slope, moments);
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input_data) {
    target.count += source.count;
    target.sum_x += source.sum_x;
    target.sum_y += source.sum_y;
    RegrSlopeOperation::Combine<RegrSlopeState, OP>(source.slope, target.slope,
                                                    aggr_input_data);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0 || state.slope.var_pop.dsquared == 0) {
      finalize_data.ReturnNull();
      return;
    }
    RegrSlopeOperation::Finalize<T, RegrSlopeState>(state.slope, target,
                                                    finalize_data);
    auto x_avg = state.sum_x / state.count;
    auto y_avg = state.sum_y / state.count;
    target = y_avg - target * x_avg;
  }
};

}  // namespace

AggregateFunction RegrInterceptFun::GetFunction() {
  auto fun =
    AggregateFunction::BinaryAggregate<RegrInterceptState, double, double,
                                       double, RegrInterceptOperation>(
      LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("y");
  fun.GetSignature().GetParameter(1).SetName("x");
  return fun;
}

}  // namespace duckdb
