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

#include "server/parser/tableref/empty.hpp"

#include "server/planner/binder.hpp"
#include "server/planner/operator/dummy_scan.hpp"

namespace duckdb {

BoundStatement Binder::Bind(EmptyTableRef& ref) {
  BoundStatement result;
  result.plan = std::make_unique<LogicalDummyScan>(GenerateTableIndex());
  return result;
}

}  // namespace duckdb
