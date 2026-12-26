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

#include "iresearch/execution/operator/helper/physical_prepare.hpp"
#include "iresearch/execution/operator/scan/physical_dummy_scan.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_prepare.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalPrepare& op) {
  // Generate the physical plan only if all parameters are bound.
  // Otherwise, the physical plan is never used.
  D_ASSERT(op.children.size() <= 1);
  if (op.prepared->properties.bound_all_parameters &&
      !op.prepared->properties.always_require_rebind && !op.children.empty()) {
    PhysicalPlanGenerator inner_planner(context);
    op.prepared->physical_plan = inner_planner.PlanInternal(*op.children[0]);
    op.prepared->types = op.prepared->physical_plan->Root().types;
  }
  op.prepared->uses->Finish(context);
  return Make<PhysicalPrepare>(op.name, std::move(op.prepared),
                               op.estimated_cardinality);
}

}  // namespace duckdb
