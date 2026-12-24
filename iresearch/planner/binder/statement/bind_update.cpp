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
#include "iresearch/parser/parsed_data/write_info.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_default_expression.hpp"
#include "iresearch/planner/expression_binder/update_binder.hpp"
#include "iresearch/planner/expression_binder/where_binder.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/planner/tableref/bound_joinref.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

void Binder::BindAssignments(
  UpdateSetInfo& set, const WriteTarget& target, const LogicalGet& get,
  optional_ptr<std::unique_ptr<LogicalOperator>> root,
  AssignedValues& assigned) {
  SDB_ASSERT(set.columns.size() == set.expressions.size());
  std::vector<uint32_t> columns;
  columns.reserve(set.columns.size());
  std::vector<bool> is_assigned(target.columns.size());
  for (size_t i = 0; i < set.columns.size(); ++i) {
    const auto& name = set.columns[i];
    const auto found = target.Find(name);
    if (!found) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("Referenced update column ", name, " not found in table!\n",
                target.ColumnsLike(name)));
    }
    const auto column = *found;
    if (target.IsGenerated(column)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_GENERATED_ALWAYS),
                      ERR_MSG("Cant update column \"", name,
                              "\" because it is a generated column!"));
    }
    if (is_assigned[column]) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Multiple assignments to same column \"", name, "\""));
    }
    is_assigned[column] = true;
    columns.push_back(column);

    auto& expression = set.expressions[i];
    const auto& type = *target.columns[column].type;
    if (expression->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
      if (target.ServerFills()) {
        assigned.columns.emplace_back(target.columns[column].in_row);
        assigned.values.push_back(
          std::make_unique<BoundDefaultExpression>(type));
      } else {
        assigned.Add(target, column, BindValue(target, column, nullptr));
      }
      continue;
    }
    UpdateBinder binder{*this, context};
    if (!target.KeepsGivenType(column)) {
      binder.target_type = type;
    }
    auto value = binder.Bind(expression);
    if (root) {
      PlanSubqueries(value, *root);
    }
    assigned.Add(target, column, BindValue(target, column, std::move(value)));
  }
  NoteWritten(target, columns);
  RequireColumns(target, sdb::catalog::AclMode::Update, columns);
  BindGeneratedColumns(target, get, assigned);
}

bool Binder::BindUpdatedRow(const WriteTarget& target, const LogicalGet& get,
                            bool whole_row, AssignedValues& assigned) {
  const bool in_place = sdb::connector::UpdatesInPlace(
    context, target.relation, assigned.columns);
  if (in_place && !whole_row) {
    return false;
  }
  std::vector<bool> is_assigned(target.rows.size());
  for (const auto column : assigned.columns) {
    is_assigned[column.index] = true;
  }
  for (size_t i = 0; i < target.rows.size(); ++i) {
    if (!is_assigned[i]) {
      assigned.Add(target, target.rows[i], ReadColumn(get, target.rows[i]));
    }
  }
  return !in_place;
}

BoundStatement Binder::Bind(UpdateStatement& statement) {
  return Bind(*statement.node);
}

BoundStatement Binder::BindNode(UpdateQueryNode& node) {
  auto scan = BindTarget(*node.table, TableRefUse::DML_TARGET);
  const auto target =
    TargetOf(scan, *node.table, "Can only update base table");
  if (auto expanded =
        TryExpandTriggers(node, target, TriggerEventType::UPDATE_EVENT)) {
    return std::move(*expanded);
  }
  const auto& get = scan.plan->Cast<LogicalGet>();
  auto root = [&] {
    if (!node.from_table) {
      return std::move(scan.plan);
    }
    const auto from = CreateBinder(context, this);
    BoundJoinRef product{JoinRefType::CROSS};
    product.left = std::move(scan);
    product.right = from->Bind(*node.from_table);
    MoveCorrelatedExpressions(*from);
    bind_context.AddContext(std::move(from->bind_context));
    return CreatePlan(product);
  }();

  const auto& bases = global_binder_state->trigger_bases;
  const auto base = bases.find(&node);
  const bool captures = base != bases.end() && base->second.old_row;
  auto update = std::make_unique<LogicalUpdate>(target.relation);
  update->table_index = GenerateTableIndex();
  update->return_chunk = captures || !node.returning_list.empty();
  update->capture_old_rows = captures;
  update->row_id_handling = node.from_table ? RowIdHandling::KEEP_FIRST
                                            : RowIdHandling::ASSUME_UNIQUE;

  if (node.set_info->condition) {
    WhereBinder binder{*this, context};
    auto condition = binder.Bind(node.set_info->condition);
    PlanSubqueries(condition, root);
    auto filter = std::make_unique<LogicalFilter>(std::move(condition));
    filter->AddChild(std::move(root));
    root = std::move(filter);
  }

  std::vector<std::unique_ptr<Expression>> projected;
  AssignedValues assigned{
    .projection = GenerateTableIndex(),
    .projected = projected,
    .columns = update->columns,
    .values = update->expressions,
  };
  BindAssignments(*node.set_info, target, get, root, assigned);
  update->update_column_count = update->columns.size();
  RequireCalls(target, update->columns);
  const bool rewrites =
    BindUpdatedRow(target, get, update->return_chunk, assigned);
  update->update_is_del_and_insert = rewrites || captures;
  if (captures) {
    update->old_row_columns = BindOldRow(target, get, projected);
  }
  BindRowId(get, projected);
  auto rows = std::make_unique<LogicalProjection>(assigned.projection,
                                                  std::move(projected));
  rows->AddChild(std::move(root));
  EvaluateOnce(*rows);
  update->AddChild(std::move(rows));

  if (node.returning_list.empty()) {
    return CountOf(std::move(update));
  }
  const auto index = update->table_index;
  auto returned = target.RowColumns();
  auto result =
    BindReturning(std::move(node.returning_list),
                  WrittenRows(node, target, index, returned, {}));
  if (captures) {
    for (size_t i = 0; i < target.rows.size(); ++i) {
      const auto& column = target.columns[target.rows[i]];
      ReturnHidden(result, column.name, *column.type,
                   {index, ProjectionIndex(target.rows.size() + i)});
    }
  }
  result.plan->AddChild(std::move(update));
  return result;
}

}  // namespace duckdb
