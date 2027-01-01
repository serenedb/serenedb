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

#include "server/execution/projection/pivot.hpp"

#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/pivot.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalPivot& op) {
  D_ASSERT(op.children.size() == 1);
  auto& plan = CreatePlan(*op.children[0]);
  return Make<PhysicalPivot>(std::move(op.types), plan,
                             std::move(op.bound_pivot));
}

}  // namespace duckdb
