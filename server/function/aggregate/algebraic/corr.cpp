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
  return MakePairAggregate<CorrState, CorrOperation>();
}

}  // namespace duckdb
