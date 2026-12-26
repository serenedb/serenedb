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

// REGR_COUNT(y, x)

#include "iresearch/core_functions/aggregate/algebraic/covar.hpp"
#include "iresearch/core_functions/aggregate/algebraic/stddev.hpp"
#include "iresearch/function/aggregate_function.hpp"

namespace duckdb {

struct RegrCountFunction {
  static constexpr bool PLAIN_STATE = true;

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target += source;
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    target = static_cast<T>(state);
  }
  static bool IgnoreNull() { return true; }
  template<typename A_TYPE, typename B_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const A_TYPE&, const B_TYPE&,
                        AggregateBinaryInput&) {
    state += 1;
  }
};

}  // namespace duckdb
