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

#include "server/execution/command/prepare.hpp"

#include "server/execution/plan/generator.hpp"
#include "server/execution/scan/dummy_scan.hpp"
#include "server/planner/operator/prepare.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalPrepare& op) {
  D_ASSERT(op.children.size() <= 1);
  if (!op.children.empty() && !op.prepared->NeedsValues()) {
    PhysicalPlanGenerator inner_planner(context);
    op.prepared->physical_plan = inner_planner.PlanInternal(*op.children[0]);
    op.prepared->types = op.prepared->physical_plan->Root().types;
  }
  op.prepared->uses->Finish(context);
  return Make<PhysicalPrepare>(op.name, std::move(op.prepared),
                               op.estimated_cardinality);
}

}  // namespace duckdb
