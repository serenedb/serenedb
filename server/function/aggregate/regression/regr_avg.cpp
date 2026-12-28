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

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/aggregate/regression/functions.hpp"
#include "server/function/set.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {
namespace {

struct RegrState {
  static constexpr const char* STATE_NAMES[] = {"sum", "count"};
  using STATE_TYPE = StructStateType<double, uint64_t>;

  double sum;
  uint64_t count;
};

struct RegrAvgFunction {
  static constexpr bool PLAIN_STATE = true;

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
  static bool IgnoreNull() { return true; }
};
struct RegrAvgXFunction : RegrAvgFunction {
  template<typename A_TYPE, typename B_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const A_TYPE& y, const B_TYPE& x,
                        AggregateBinaryInput& idata) {
    state.sum += x;
    state.count++;
  }
};

struct RegrAvgYFunction : RegrAvgFunction {
  template<typename A_TYPE, typename B_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const A_TYPE& y, const B_TYPE& x,
                        AggregateBinaryInput& idata) {
    state.sum += y;
    state.count++;
  }
};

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
