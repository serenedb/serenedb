////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"

namespace duckdb {

BoundStatement Binder::Bind(EmptyTableRef& ref) {
  BoundStatement result;
  result.plan = std::make_unique<LogicalDummyScan>(GenerateTableIndex());
  return result;
}

}  // namespace duckdb
