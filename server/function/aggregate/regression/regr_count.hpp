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

#pragma once

// REGR_COUNT(y, x)

#include "server/function/aggregate/algebraic/covar.hpp"
#include "server/function/aggregate/algebraic/stddev.hpp"
#include "server/function/aggregate/sum_helpers.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

struct RegrCountFunction : public BaseCountOperation {
  static constexpr bool PLAIN_STATE = true;

  static bool IgnoreNull() { return true; }
  template<typename A_TYPE, typename B_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const A_TYPE&, const B_TYPE&,
                        AggregateBinaryInput&) {
    state += 1;
  }
  template<typename A_TYPE, typename B_TYPE, typename STATE>
  static void BatchUpdate(STATE& state, const A_TYPE*, const B_TYPE*,
                          const SelectionVector& ysel,
                          const SelectionVector& xsel,
                          const ValidityMask& yvalidity,
                          const ValidityMask& xvalidity, idx_t count,
                          AggregateInputData&) {
    if (yvalidity.CannotHaveNull() && xvalidity.CannotHaveNull()) {
      state += count;
      return;
    }
    STATE rows = 0;
    for (idx_t i = 0; i < count; i++) {
      rows += yvalidity.RowIsValid(ysel.get_index(i)) &&
              xvalidity.RowIsValid(xsel.get_index(i));
    }
    state += rows;
  }
};

}  // namespace duckdb
