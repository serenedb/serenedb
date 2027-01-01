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

#include "server/execution/projection/unnest.hpp"

#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/unnest.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalUnnest& op) {
  D_ASSERT(op.children.size() == 1);
  auto& plan = CreatePlan(*op.children[0]);
  auto& unnest = Make<PhysicalUnnest>(op.types, std::move(op.expressions),
                                      op.estimated_cardinality);
  unnest.children.push_back(plan);
  return unnest;
}

}  // namespace duckdb
