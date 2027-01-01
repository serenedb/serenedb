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

#include "server/function/aggregate/algebraic/stddev.hpp"

#include "server/function/aggregate/algebraic/functions.hpp"
#include "server/function/set.hpp"

namespace duckdb {

AggregateFunction StdDevSampFun::GetFunction() {
  return AggregateFunction::UnaryAggregate<StddevState, double, double,
                                           STDDevSampOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, "x");
}

AggregateFunction StdDevPopFun::GetFunction() {
  return AggregateFunction::UnaryAggregate<StddevState, double, double,
                                           STDDevPopOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, "x");
}

AggregateFunction VarPopFun::GetFunction() {
  return AggregateFunction::UnaryAggregate<StddevState, double, double,
                                           VarPopOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, "x");
}

AggregateFunction VarSampFun::GetFunction() {
  return AggregateFunction::UnaryAggregate<StddevState, double, double,
                                           VarSampOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, "x");
}

AggregateFunction StandardErrorOfTheMeanFun::GetFunction() {
  return AggregateFunction::UnaryAggregate<StddevState, double, double,
                                           StandardErrorOfTheMeanOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE, "x");
}

}  // namespace duckdb
