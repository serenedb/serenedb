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

#include "server/execution/command/set.hpp"

#include "server/execution/command/set_variable.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/set.hpp"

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
