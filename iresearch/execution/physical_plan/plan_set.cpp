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

#include "iresearch/execution/operator/helper/physical_set.hpp"
#include "iresearch/execution/operator/helper/physical_set_variable.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_set.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalSet& op) {
  // Set a config setting.
  if (op.children.empty()) {
    return Make<PhysicalSet>(std::move(op.values), op.scope, op.statement,
                             op.estimated_cardinality);
  }

  // Set a variable.
  auto& plan = CreatePlan(*op.children[0]);
  auto& set_variable =
    Make<PhysicalSetVariable>(op.values.front().name, op.estimated_cardinality);
  set_variable.children.push_back(plan);
  return set_variable;
}

}  // namespace duckdb
