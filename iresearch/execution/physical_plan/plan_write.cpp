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

#include <memory>
#include <utility>
#include <vector>

#include "connector/relation_plan.hpp"
#include "iresearch/execution/operator/persistent/physical_merge_into.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/operator/logical_merge_into.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalInsert& op) {
  auto& rows = CreatePlan(*op.children[0]);
  return sdb::connector::PlanWrite(context, *this, op.relation, op, rows);
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalUpdate& op) {
  auto& rows = CreatePlan(*op.children[0]);
  return sdb::connector::PlanWrite(context, *this, op.relation, op, rows);
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalDelete& op) {
  auto& rows = CreatePlan(*op.children[0]);
  return sdb::connector::PlanWrite(context, *this, op.relation, op, rows);
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalMergeInto& op) {
  op.estimated_cardinality = op.EstimateCardinality(context);
  auto& rows = CreatePlan(*op.children[0]);
  return sdb::connector::PlanMerge(context, *this, op, rows);
}

PhysicalOperator& PlanMergeActionSource(PhysicalPlanGenerator& planner,
                                        PhysicalOperator& merge_input,
                                        MergeActionCondition condition,
                                        MergeIntoOperator& action) {
  auto& source = planner.Make<PhysicalMergeActionSource>(
    merge_input.types, merge_input.estimated_cardinality, condition,
    action.action_type, true);
  action.source = downCast<PhysicalMergeActionSource>(source);
  action.source->merge_input = merge_input;
  if (action.expressions.empty()) {
    return source;
  }
  std::vector<LogicalType> types;
  types.reserve(action.expressions.size());
  for (const auto& expression : action.expressions) {
    types.push_back(expression->GetReturnType());
  }
  auto& projection = planner.Make<PhysicalProjection>(
    std::move(types), std::exchange(action.expressions, {}),
    merge_input.estimated_cardinality);
  projection.children.push_back(source);
  return projection;
}

}  // namespace duckdb
