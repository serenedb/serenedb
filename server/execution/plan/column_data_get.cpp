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

#include "server/planner/operator/column_data_get.hpp"

#include "server/execution/plan/generator.hpp"
#include "server/execution/scan/column_data_scan.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalColumnDataGet& op) {
  D_ASSERT(op.children.empty());
  D_ASSERT(op.collection);
  op.ResolveOperatorTypes();
  return Make<PhysicalColumnDataScan>(
    op.types, PhysicalOperatorType::COLUMN_DATA_SCAN, op.estimated_cardinality,
    std::move(op.collection), op.GetColumnIds());
}

}  // namespace duckdb
