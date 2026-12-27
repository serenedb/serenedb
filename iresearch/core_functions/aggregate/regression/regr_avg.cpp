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

#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/core_functions/aggregate/algebraic/pair_moments.hpp"
#include "iresearch/core_functions/aggregate/regression_functions.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"

namespace duckdb {
namespace {

struct RegrState {
  static constexpr const char* STATE_NAMES[] = {"sum", "count"};
  using STATE_TYPE = StructStateType<double, uint64_t>;

  double sum;
  uint64_t count;
};

template<double PairMoments::* SUM>
struct RegrAvgFunction : public PairAggregate<RegrAvgFunction<SUM>> {
  static PairMoments Moments(const RegrState& state) {
    PairMoments moments{.count = state.count};
    moments.*SUM = state.sum;
    return moments;
  }

  static void SetMoments(RegrState& state, const PairMoments& moments) {
    state = {moments.*SUM, moments.count};
  }

  static PairMoments BatchMoments(const double* y, const double* x,
                                  idx_t rows) {
    return PairMoments::MeansOf(y, x, rows);
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target.sum += source.sum;
    target.count += source.count;
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      target = state.sum / (double)state.count;
    }
  }
};

using RegrAvgXFunction = RegrAvgFunction<&PairMoments::sum_x>;
using RegrAvgYFunction = RegrAvgFunction<&PairMoments::sum_y>;

}  // namespace

AggregateFunction RegrAvgxFun::GetFunction() {
  auto fun = AggregateFunction::BinaryAggregate<RegrState, double, double,
                                                double, RegrAvgXFunction>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("y");
  fun.GetSignature().GetParameter(1).SetName("x");
  return fun;
}

AggregateFunction RegrAvgyFun::GetFunction() {
  auto fun = AggregateFunction::BinaryAggregate<RegrState, double, double,
                                                double, RegrAvgYFunction>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("y");
  fun.GetSignature().GetParameter(1).SetName("x");
  return fun;
}

}  // namespace duckdb
