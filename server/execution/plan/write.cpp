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

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/dml/merge_into.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/planner/operator/delete.hpp"
#include "server/planner/operator/insert.hpp"
#include "server/planner/operator/merge_into.hpp"
#include "server/planner/operator/update.hpp"
#include "server/planner/relation/plan.hpp"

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
  const auto project =
    [&](PhysicalOperator& input,
        std::vector<std::unique_ptr<Expression>>& values) -> PhysicalOperator& {
    if (values.empty()) {
      return input;
    }
    std::vector<LogicalType> types;
    types.reserve(values.size());
    for (const auto& value : values) {
      types.push_back(value->GetReturnType());
    }
    auto& projection = planner.Make<PhysicalProjection>(
      std::move(types), std::exchange(values, {}),
      merge_input.estimated_cardinality);
    projection.children.push_back(input);
    return projection;
  };
  return project(project(source, action.shared), action.expressions);
}

}  // namespace duckdb
