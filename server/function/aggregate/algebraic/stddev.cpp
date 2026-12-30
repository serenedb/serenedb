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
  auto fun = AggregateFunction::UnaryAggregate<StddevState, double, double,
                                               STDDevSampOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("x");
  fun.SetNeverFails();
  return fun;
}

AggregateFunction StdDevPopFun::GetFunction() {
  auto fun = AggregateFunction::UnaryAggregate<StddevState, double, double,
                                               STDDevPopOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("x");
  fun.SetNeverFails();
  return fun;
}

AggregateFunction VarPopFun::GetFunction() {
  auto fun = AggregateFunction::UnaryAggregate<StddevState, double, double,
                                               VarPopOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("x");
  fun.SetNeverFails();
  return fun;
}

AggregateFunction VarSampFun::GetFunction() {
  auto fun = AggregateFunction::UnaryAggregate<StddevState, double, double,
                                               VarSampOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("x");
  fun.SetNeverFails();
  return fun;
}

AggregateFunction StandardErrorOfTheMeanFun::GetFunction() {
  auto fun = AggregateFunction::UnaryAggregate<StddevState, double, double,
                                               StandardErrorOfTheMeanOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("x");
  fun.SetNeverFails();
  return fun;
}

}  // namespace duckdb
