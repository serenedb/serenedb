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

#include "server/execution/order/order.hpp"

#include "server/execution/join/join.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/order.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalOrder& op) {
  D_ASSERT(op.children.size() == 1);

  auto& plan = CreatePlan(*op.children[0]);
  if (op.orders.empty()) {
    return plan;
  }

  auto projection_map =
    PhysicalJoin::FillProjectionMap(plan, op.projection_map);
  auto& order = Make<PhysicalOrder>(
    context, plan.types, op.types, std::move(op.orders),
    std::move(projection_map), std::nullopt, op.estimated_cardinality);
  order.children.push_back(plan);
  return order;
}

}  // namespace duckdb
