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

#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/aggregate/operators.hpp"

namespace duckdb {
namespace {

template<typename REDUCE_OP>
struct BoolOperation : public ReduceAggregate<REDUCE_OP> {};

template<typename REDUCE_OP>
AggregateFunction MakeBoolAggregate() {
  auto result = AggregateFunction::UnaryAggregate<ReduceState<bool>, bool, bool,
                                                  BoolOperation<REDUCE_OP>>(
    LogicalType::BOOLEAN, LogicalType::BOOLEAN, "arg");
  result.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  result.SetDistinctDependent(
    AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
  return result;
}

}  // namespace

AggregateFunction BoolOrFun::GetFunction() {
  return MakeBoolAggregate<LogicalOr>();
}

AggregateFunction BoolAndFun::GetFunction() {
  return MakeBoolAggregate<LogicalAnd>();
}

}  // namespace duckdb
