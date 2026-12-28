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

#include "server/execution/scan/empty_result.hpp"

#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/empty_result.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalEmptyResult& op) {
  D_ASSERT(op.children.size() == 0);
  return Make<PhysicalEmptyResult>(op.types, op.estimated_cardinality);
}

}  // namespace duckdb
