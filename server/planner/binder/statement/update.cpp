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

#include "server/parser/query_node/update.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/parser/info/write.hpp"
#include "server/parser/statement/update.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/default.hpp"
#include "server/planner/expression_binder/update.hpp"
#include "server/planner/expression_binder/where.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/update.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/table_binding.hpp"
#include "server/planner/tableref/join.hpp"

namespace duckdb {
namespace {

std::unique_ptr<Expression> FieldOf(std::unique_ptr<Expression> row,
                                    size_t field, size_t fields) {
  const auto known = StructType::GetChildCount(row->GetReturnType());
  if (known != fields && known != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("number of columns does not match number of values"));
  }
  return ExtractField(std::move(row), known == 1 ? 0 : field);
}

}  // namespace

void Binder::BindAssignments(
  UpdateSetInfo& set, const WriteTarget& target, const LogicalGet& get,
  optional_ptr<std::unique_ptr<LogicalOperator>> root,
  AssignedValues& assigned) {
  SDB_ASSERT(set.columns.size() == set.expressions.size());
  std::vector<uint32_t> columns;
  columns.reserve(set.columns.size());
  std::vector<bool> is_assigned(target.columns.size());
  std::unique_ptr<ParsedExpression> source;
  std::unique_ptr<Expression> row;
  size_t first = 0;
  size_t fields = 0;
  for (size_t i = 0; i < set.columns.size(); ++i) {
    if (i >= first + fields) {
      first = i;
      fields = set.FieldsOfRow(i);
      row.reset();
    }
    const std::string_view name = set.columns[i];
    const auto column = target.Get(name);
    if (is_assigned[column]) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("multiple assignments to same column \"", name, "\""));
    }
    is_assigned[column] = true;
    columns.push_back(column);

    auto& expression = set.expressions[i];
    const bool is_default =
      expression->GetExpressionType() == ExpressionType::VALUE_DEFAULT;
    if (target.IsGenerated(column)) {
      if (!is_default) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_GENERATED_ALWAYS),
          ERR_MSG("column \"", name, "\" can only be updated to DEFAULT"),
          ERR_DETAIL("Column \"", name, "\" is a generated column."));
      }
      continue;
    }
    if (!is_default && !target.source &&
        target.columns[column].identity ==
          sdb::catalog::Column::Identity::Always) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_GENERATED_ALWAYS),
        ERR_MSG("column \"", name, "\" can only be updated to DEFAULT"),
        ERR_DETAIL("Column \"", name,
                   "\" is an identity column defined as GENERATED ALWAYS."));
    }
    const auto& type = *target.columns[column].type;
    if (is_default) {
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
    const bool keeps_type = target.KeepsGivenType(column);
    std::unique_ptr<Expression> value;
    if (fields == 0) {
      if (!keeps_type) {
        binder.target_type = type;
      }
      value = binder.Bind(expression);
      if (root) {
        PlanSubqueries(value, *root);
      }
    } else {
      if (!row) {
        source = GetRecorder() ? expression->Copy() : nullptr;
        row = binder.Bind(expression);
        if (root) {
          PlanSubqueries(row, *root);
        } else {
          const auto row_type = row->GetReturnType();
          const auto position =
            ColumnBinding::PushExpression(assigned.projected, std::move(row));
          row = std::make_unique<BoundColumnRefExpression>(
            row_type, ColumnBinding{assigned.projection, position});
        }
      } else if (auto recorder = GetRecorder()) {
        recorder->SameAs(*expression, *source);
      }
      value = FieldOf(row->Copy(), i - first, fields);
      if (!keeps_type) {
        value =
          BoundCastExpression::AddCastToType(*this, std::move(value), type);
      }
    }
    assigned.Add(target, column, BindValue(target, column, std::move(value)));
  }
  NoteWritten(target, columns, set.columns);
  RequireColumns(target, sdb::catalog::AclMode::Update, columns);
  BindGeneratedColumns(target, get, assigned);
}

bool Binder::BindUpdatedRow(const WriteTarget& target, const LogicalGet& get,
                            bool whole_row, AssignedValues& assigned) {
  const bool in_place =
    !assigned.columns.empty() &&
    sdb::connector::UpdatesInPlace(context, target.relation, assigned.columns);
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
  const auto target = TargetOf(scan, *node.table, "update");
  if (auto expanded = TryExpandTriggers(node, target)) {
    return std::move(*expanded);
  }
  const auto& get = downCast<LogicalGet>(*scan.plan);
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
  auto update = std::make_unique<LogicalUpdate>(target.relation, GetRunScope());
  update->table_index = GenerateTableIndex();
  scope->writes.push_back(update->table_index);
  update->return_chunk = captures || !node.returning_list.empty();
  update->capture_old_rows = captures;
  update->row_id_handling =
    node.from_table ? RowIdHandling::KEEP_FIRST : RowIdHandling::ASSUME_UNIQUE;

  if (node.set_info->condition) {
    WhereBinder binder{*this, context};
    auto condition = binder.Bind(node.set_info->condition);
    root = PlanFilter(std::move(condition), std::move(root));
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
  RequireIndexCalls(target, update->columns);
  const bool rewrites =
    BindUpdatedRow(target, get, update->return_chunk, assigned);
  update->update_is_del_and_insert = rewrites || captures;
  if (captures) {
    update->old_row_columns = BindOldRow(target, get, projected);
  }
  std::vector<std::unique_ptr<Expression>> row_id;
  BindRowId(get, row_id);
  const auto index = update->table_index;
  BoundStatement result;
  if (!node.returning_list.empty()) {
    auto returned = target.RowColumns();
    const bool for_triggers = base != bases.end();
    result = BindReturning(
      {std::move(node.returning_names), std::move(node.returning_list)},
      {
        .node = node,
        .target = target,
        .index = index,
        .columns = returned,
        .scan = for_triggers ? nullptr : &get,
        .joined = !for_triggers,
      });
    for (auto& column : PassColumns(*update, result)) {
      update->expressions.push_back(std::make_unique<BoundColumnRefExpression>(
        column->GetReturnType(),
        ColumnBinding(assigned.projection, ProjectionIndex(projected.size()))));
      projected.push_back(std::move(column));
    }
  }
  absl::c_move(row_id, std::back_inserter(projected));
  auto rows = std::make_unique<LogicalProjection>(assigned.projection,
                                                  std::move(projected));
  rows->AddChild(std::move(root));
  EvaluateOnce(*rows);
  update->AddChild(std::move(rows));

  if (!result.plan) {
    return CountOf(std::move(update));
  }
  if (captures) {
    for (size_t i = 0; i < target.rows.size(); ++i) {
      const auto& column = target.columns[target.rows[i]];
      ReturnHidden(result, column.name, *column.type,
                   {index, ProjectionIndex(target.rows.size() + i)});
    }
  }
  ReturnFrom(std::move(update), result);
  return result;
}

}  // namespace duckdb
