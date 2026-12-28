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

// REGR_SLOPE(y, x)
// Returns the slope of the linear regression line for non-null pairs in a
// group. It is computed for non-null pairs using the following formula:
// COVAR_POP(x,y) / VAR_POP(x)

//! Input : Any numeric type
//! Output : Double

#include "server/function/aggregate/regression/regr_slope.hpp"

#include "server/function/aggregate/algebraic/functions.hpp"
#include "server/function/aggregate/regression/functions.hpp"

namespace duckdb {

AggregateFunction RegrSlopeFun::GetFunction() {
  auto fun = AggregateFunction::BinaryAggregate<RegrSlopeState, double, double,
                                                double, RegrSlopeOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("y");
  fun.GetSignature().GetParameter(1).SetName("x");
  return fun;
}

}  // namespace duckdb
