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

#include "server/execution/scan/dummy_scan.hpp"

#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/dummy_scan.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalDummyScan& op) {
  D_ASSERT(op.children.empty());
  return Make<PhysicalDummyScan>(op.types, op.estimated_cardinality);
}

}  // namespace duckdb
