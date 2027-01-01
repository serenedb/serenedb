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

#include "server/function/aggregate/algebraic/covar.hpp"

#include "server/function/aggregate/algebraic/functions.hpp"

namespace duckdb {

AggregateFunction CovarPopFun::GetFunction() {
  return MakePairAggregate<CovarState, CovarPopOperation>();
}

AggregateFunction CovarSampFun::GetFunction() {
  return MakePairAggregate<CovarState, CovarSampOperation>();
}

}  // namespace duckdb
