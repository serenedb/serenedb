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

#include "server/execution/join/cross_product.hpp"

#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/unique_keys.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalCrossProduct& op) {
  D_ASSERT(op.children.size() == 2);
  const auto order = SourceOfRows(*op.children[1]).ReturnsOneRow()
                       ? OrderPreservationType::INSERTION_ORDER
                       : OrderPreservationType::NO_ORDER;
  auto& left = CreatePlan(*op.children[0]);
  auto& right = CreatePlan(*op.children[1]);
  return Make<PhysicalCrossProduct>(op.types, left, right, order,
                                    op.estimated_cardinality);
}

}  // namespace duckdb
