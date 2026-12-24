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

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/execution/operator/persistent/physical_merge_into.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/operator/logical_merge_into.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/utils/containers/reserve.hpp"

namespace duckdb {
namespace {

std::unique_ptr<MergeIntoOperator> PlanAction(ClickHouseCatalog& catalog,
                                              ClientContext& context,
                                              LogicalMergeInto& op,
                                              PhysicalPlanGenerator& planner,
                                              BoundMergeIntoAction& action,
                                              PhysicalOperator& plan) {
  auto result = std::make_unique<MergeIntoOperator>();
  result->action_type = action.action_type;
  result->condition = std::move(action.condition);
  std::vector<std::unique_ptr<BoundConstraint>> constraints;
  constraints.reserve(op.bound_constraints.size());
  for (const auto& constraint : op.bound_constraints) {
    constraints.push_back(constraint->Copy());
  }
  switch (action.action_type) {
    case MergeActionType::MERGE_UPDATE: {
      if (action.columns.empty()) {
        result->action_type = MergeActionType::MERGE_DO_NOTHING;
        break;
      }
      LogicalUpdate update{op.table};
      irs::containers::ReserveMore(update.bound_defaults,
                                   op.bound_defaults.size());
      for (const auto& value : op.bound_defaults) {
        update.bound_defaults.push_back(value->Copy());
      }
      update.bound_constraints = std::move(constraints);
      update.expressions = std::move(action.expressions);
      update.columns = std::move(action.columns);
      update.update_is_del_and_insert = action.update_is_del_and_insert;
      update.update_column_count = action.update_column_count;
      result->op = catalog.PlanUpdate(context, planner, update, plan);
      break;
    }
    case MergeActionType::MERGE_DELETE: {
      LogicalDelete erase{op.table, TableIndex{0}};
      erase.expressions.push_back(std::make_unique<BoundReferenceExpression>(
        LogicalType::BIGINT, op.row_id_start));
      erase.bound_constraints = std::move(constraints);
      result->op = catalog.PlanDelete(context, planner, erase, plan);
      break;
    }
    case MergeActionType::MERGE_INSERT: {
      LogicalInsert insert{op.table, TableIndex{0}};
      insert.bound_constraints = std::move(constraints);
      insert.columns = std::move(action.columns);
      irs::containers::ReserveMore(insert.bound_defaults,
                                   op.bound_defaults.size());
      for (const auto& value : op.bound_defaults) {
        insert.bound_defaults.push_back(value->Copy());
      }
      result->expressions = std::move(action.expressions);
      result->op = catalog.PlanInsert(context, planner, insert, plan);
      break;
    }
    case MergeActionType::MERGE_ERROR:
      result->expressions = std::move(action.expressions);
      break;
    case MergeActionType::MERGE_DO_NOTHING:
      break;
    default:
      throw InternalException("Unsupported merge action");
  }
  return result;
}

}  // namespace

PhysicalOperator& ClickHouseCatalog::PlanMergeInto(
  ClientContext& context, PhysicalPlanGenerator& planner, LogicalMergeInto& op,
  PhysicalOperator& plan) {
  if (op.return_chunk) {
    throw NotImplementedException(
      "RETURNING is not implemented for ClickHouse MERGE INTO");
  }
  std::map<MergeActionCondition,
           std::vector<std::unique_ptr<MergeIntoOperator>>>
    actions;
  idx_t writes = 0;
  for (auto& [condition, entries] : op.actions) {
    std::vector<std::unique_ptr<MergeIntoOperator>> planned;
    planned.reserve(entries.size());
    for (auto& action : entries) {
      if (action->action_type == MergeActionType::MERGE_INSERT ||
          action->action_type == MergeActionType::MERGE_UPDATE ||
          action->action_type == MergeActionType::MERGE_DELETE) {
        ++writes;
      }
      planned.push_back(PlanAction(*this, context, op, planner, *action, plan));
    }
    actions.emplace(condition, std::move(planned));
  }
  return planner.Make<PhysicalMergeInto>(op.types, plan, std::move(actions),
                                         op.row_id_start, op.source_marker,
                                         false, op.return_chunk, writes > 1);
}

}  // namespace duckdb
