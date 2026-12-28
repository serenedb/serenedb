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

#include "iresearch/execution/operator/projection/physical_pivot.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_pivot.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalPivot& op) {
  D_ASSERT(op.children.size() == 1);
  auto& plan = CreatePlan(*op.children[0]);
  return Make<PhysicalPivot>(std::move(op.types), plan,
                             std::move(op.bound_pivot));
}

}  // namespace duckdb
