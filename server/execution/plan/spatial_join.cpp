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

#include "server/planner/operator/spatial_join.hpp"

#include "server/execution/plan/generator.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalSpatialJoin& op) {
  auto& left = CreatePlan(*op.children[0]);
  auto& right = CreatePlan(*op.children[1]);
  return Make<PhysicalSpatialJoin>(
    op, left, right, std::move(op.spatial_predicate), op.join_type,
    op.estimated_cardinality, op.has_const_distance, op.const_distance,
    std::move(op.filter_pushdown_targets));
}

}  // namespace duckdb
