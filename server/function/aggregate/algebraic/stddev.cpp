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
namespace {

template<typename OP>
AggregateFunction VarianceFunction() {
  auto fun = AggregateFunction::UnaryAggregate<StddevState, double, double, OP>(
    LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("x");
  fun.SetHasExactRuns(false);
  return fun;
}

}  // namespace

AggregateFunction StdDevSampFun::GetFunction() {
  return VarianceFunction<STDDevSampOperation>();
}

AggregateFunction StdDevPopFun::GetFunction() {
  return VarianceFunction<STDDevPopOperation>();
}

AggregateFunction VarPopFun::GetFunction() {
  return VarianceFunction<VarPopOperation>();
}

AggregateFunction VarSampFun::GetFunction() {
  return VarianceFunction<VarSampOperation>();
}

AggregateFunction StandardErrorOfTheMeanFun::GetFunction() {
  return VarianceFunction<StandardErrorOfTheMeanOperation>();
}

}  // namespace duckdb
