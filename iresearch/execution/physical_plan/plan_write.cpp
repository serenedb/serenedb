////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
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
  action.source = source.Cast<PhysicalMergeActionSource>();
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
