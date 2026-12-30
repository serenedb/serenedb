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

#include "server/function/aggregate/algebraic/corr.hpp"

#include "server/function/aggregate/algebraic/covar.hpp"
#include "server/function/aggregate/algebraic/functions.hpp"
#include "server/function/aggregate/algebraic/stddev.hpp"
#include "server/function/set.hpp"

namespace duckdb {

AggregateFunction CorrFun::GetFunction() {
  auto fun = AggregateFunction::BinaryAggregate<CorrState, double, double,
                                                double, CorrOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("y");
  fun.GetSignature().GetParameter(1).SetName("x");
  return fun;
}

}  // namespace duckdb
