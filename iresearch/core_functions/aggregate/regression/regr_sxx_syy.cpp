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

// REGR_SXX(y, x)
// Returns REGR_COUNT(y, x) * VAR_POP(x) for non-null pairs.
// REGR_SYY(y, x)
// Returns REGR_COUNT(y, x) * VAR_POP(y) for non-null pairs.

#include "iresearch/core_functions/aggregate/algebraic_functions.hpp"
#include "iresearch/core_functions/aggregate/regression/regr_count.hpp"
#include "iresearch/core_functions/aggregate/regression_functions.hpp"

namespace duckdb {
namespace {

struct RegrSState {
  static constexpr const char* STATE_NAMES[] = {"count", "var_pop"};
  using STATE_TYPE = StructStateType<uint64_t, StddevState>;

  uint64_t count;
  StddevState var_pop;
};

template<double PairMoments::* MEAN, double PairMoments::* SQUARES>
struct RegrSOperation : public PairAggregate<RegrSOperation<MEAN, SQUARES>> {
  static PairMoments Moments(const RegrSState& state) {
    PairMoments moments{.count = state.count};
    moments.*MEAN = state.var_pop.mean;
    moments.*SQUARES = state.var_pop.dsquared;
    return moments;
  }

  static void SetMoments(RegrSState& state, const PairMoments& moments) {
    state = {moments.count, {moments.count, moments.*MEAN, moments.*SQUARES}};
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input_data) {
    RegrCountFunction::Combine<uint64_t, OP>(source.count, target.count,
                                             aggr_input_data);
    STDDevBaseOperation::Combine<StddevState, OP>(
      source.var_pop, target.var_pop, aggr_input_data);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.var_pop.count == 0) {
      finalize_data.ReturnNull();
      return;
    }
    RegrCountFunction::Finalize<T, uint64_t>(state.count, target,
                                             finalize_data);
    target *= state.var_pop.dsquared / state.var_pop.count;
  }
};

using RegrSXXOperation =
  RegrSOperation<&PairMoments::mean_x, &PairMoments::squares_x>;
using RegrSYYOperation =
  RegrSOperation<&PairMoments::mean_y, &PairMoments::squares_y>;

}  // namespace

AggregateFunction RegrSXXFun::GetFunction() {
  auto fun = AggregateFunction::BinaryAggregate<RegrSState, double, double,
                                                double, RegrSXXOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("y");
  fun.GetSignature().GetParameter(1).SetName("x");
  return fun;
}

AggregateFunction RegrSYYFun::GetFunction() {
  auto fun = AggregateFunction::BinaryAggregate<RegrSState, double, double,
                                                double, RegrSYYOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("y");
  fun.GetSignature().GetParameter(1).SetName("x");
  return fun;
}

}  // namespace duckdb
