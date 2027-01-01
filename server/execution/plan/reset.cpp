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

#include "server/execution/command/reset.hpp"

#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/reset.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalReset& op) {
  return Make<PhysicalReset>(op.name, op.scope, op.statement,
                             op.estimated_cardinality);
}

}  // namespace duckdb
