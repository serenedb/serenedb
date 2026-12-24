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

#include <absl/algorithm/container.h>

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "connector/relation_plan.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/parsed_data/write_info.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/tableref/bound_ref_wrapper.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_binder/insert_binder.hpp"
#include "iresearch/planner/expression_binder/projection_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_merge_into.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

struct MergeRows {
  std::unique_ptr<Expression> Project(std::unique_ptr<Expression> value) const {
    auto type = value->GetReturnType();
    const auto position =
      ColumnBinding::PushExpression(projected, std::move(value));
    return std::make_unique<BoundColumnRefExpression>(
      std::move(type), ColumnBinding{projection, position});
  }

  const WriteTarget& target;
  const LogicalGet& get;
  std::span<const StarColumn> source;
  TableIndex projection;
  std::vector<std::unique_ptr<Expression>>& projected;
  bool returns_rows;
  bool inserts_checked;
};

namespace {

using sdb::catalog::AclMode;

bool ReadsWholeSource(const MergeIntoAction& action) {
  switch (action.action_type) {
    case MergeActionType::MERGE_INSERT:
      return action.column_order == InsertColumnOrder::INSERT_BY_NAME ||
             (action.expressions.empty() && !action.default_values);
    case MergeActionType::MERGE_UPDATE:
      return !action.update_info;
    default:
      return false;
  }
}

JoinType JoinOf(bool keeps_source, bool keeps_target) {
  if (keeps_source) {
    return keeps_target ? JoinType::OUTER : JoinType::LEFT;
  }
  return keeps_target ? JoinType::RIGHT : JoinType::INNER;
}

}  // namespace

void Binder::BindMergeUpdate(MergeIntoAction& action, const MergeRows& rows,
                             BoundMergeIntoAction& result) {
  const auto& target = rows.target;
  if (!action.update_info) {
    action.update_info = std::make_unique<UpdateSetInfo>();
    auto& set = *action.update_info;
    const bool by_name =
      action.column_order == InsertColumnOrder::INSERT_BY_NAME;
    if (!by_name) {
      if (auto recorder = GetRecorder()) {
        recorder->Star(target.node);
      }
      if (rows.source.size() != target.listed.size()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("Data provided for UPDATE did not match column count in "
                  "table - expected ",
                  target.listed.size(), " columns but got ",
                  rows.source.size()));
      }
      set.columns.reserve(target.listed.size());
      for (const auto column : target.listed) {
        set.columns.push_back(target.names.bound[column]);
      }
    }
    set.expressions.reserve(rows.source.size());
    for (const auto& [expression, source] : rows.source) {
      if (by_name) {
        if (action.exclude_columns.contains(source.name)) {
          continue;
        }
        set.columns.push_back(source.name);
      }
      set.expressions.push_back(expression->Copy());
    }
  }
  AssignedValues assigned{
    .projection = rows.projection,
    .projected = rows.projected,
    .columns = result.columns,
    .values = result.expressions,
  };
  BindAssignments(*action.update_info, target, rows.get, nullptr, assigned);
  result.update_column_count = result.columns.size();
  RequireCalls(target, result.columns);
  result.update_is_del_and_insert =
    BindUpdatedRow(target, rows.get, rows.returns_rows, assigned);
}

void Binder::BindMergeInsert(MergeIntoAction& action, const MergeRows& rows,
                             BoundMergeIntoAction& result) {
  const auto& target = rows.target;
  RequireCalls(target, nullptr);
  if (action.column_order == InsertColumnOrder::INSERT_BY_NAME) {
    SDB_ASSERT(action.insert_columns.empty());
    action.insert_columns.reserve(rows.source.size());
    for (const auto& column : rows.source) {
      action.insert_columns.push_back(column.source.name);
    }
  }
  RowIndexes indexes;
  const auto columns = BindInsertColumns(target, action.insert_columns,
                                         action.default_values, indexes);
  const bool is_star = action.expressions.empty();
  if (is_star && !action.default_values) {
    action.expressions.reserve(rows.source.size());
    for (const auto& column : rows.source) {
      action.expressions.push_back(column.expression->Copy());
    }
  }
  CheckInsertCount(target, columns.size(), action.expressions.size(),
                   !action.insert_columns.empty());
  if (!rows.inserts_checked) {
    RequireColumns(target, AclMode::Insert, columns);
  }
  OmitServerDefaults(target, columns, {&action.expressions, 1}, indexes);

  std::vector<std::unique_ptr<Expression>> given(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto column = columns[i];
    const auto& known = target.columns[column];
    auto& expression = action.expressions[i];
    const bool is_default =
      expression->GetExpressionType() == ExpressionType::VALUE_DEFAULT;
    if (target.IsGenerated(column)) {
      if (!is_default && !rows.inserts_checked) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_GENERATED_ALWAYS),
                        ERR_MSG(is_star ? "Cannot insert into a generated "
                                          "column \""
                                        : "Cannot insert a non-DEFAULT value "
                                          "into generated column \"",
                                known.name, "\""));
      }
      continue;
    }
    if (is_default) {
      if (target.ServerFills() &&
          indexes[PhysicalIndex{known.in_row}] == DConstants::INVALID_INDEX) {
        continue;
      }
      expression = DefaultOf(target, column);
    }
    InsertBinder binder{*this, context};
    if (!target.KeepsGivenType(column)) {
      binder.target_type = *known.type;
    }
    given[i] = rows.Project(binder.Bind(expression));
  }
  auto& row = result.expressions;
  row = BindInsertedRow(
    target, indexes, [&](idx_t position) { return std::move(given[position]); },
    result.columns);
  if (!target.has_stored_generated) {
    return;
  }
  const auto row_index = GenerateTableIndex();
  BindGeneratedColumns(target, row_index, row);
  for (const auto column : target.rows) {
    if (!target.IsStoredGenerated(column)) {
      continue;
    }
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      row[target.columns[column].in_row],
      [&](BoundColumnRefExpression& reference,
          std::unique_ptr<Expression>& used) {
        if (reference.Binding().table_index != row_index) {
          return;
        }
        auto& value = row[reference.Binding().column_index];
        if (value->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
          value = rows.Project(std::move(value));
        }
        used = value->Copy();
      });
  }
}

std::unique_ptr<BoundMergeIntoAction> Binder::BindMergeAction(
  MergeIntoAction& action, const MergeRows& rows) {
  auto result = std::make_unique<BoundMergeIntoAction>();
  result->action_type = action.action_type;
  result->on_conflict_update = action.on_conflict_update;
  const auto bind = [&](std::unique_ptr<ParsedExpression>& expression,
                        const LogicalType& type, std::string_view clause) {
    ProjectionBinder binder{*this, context, rows.projection, rows.projected,
                            std::string{clause}};
    binder.target_type = type;
    return binder.Bind(expression);
  };
  if (action.condition) {
    result->condition =
      bind(action.condition, LogicalType::BOOLEAN, "WHERE clause");
  }
  switch (action.action_type) {
    case MergeActionType::MERGE_UPDATE:
      BindMergeUpdate(action, rows, *result);
      break;
    case MergeActionType::MERGE_INSERT:
      BindMergeInsert(action, rows, *result);
      break;
    case MergeActionType::MERGE_ERROR:
      for (auto& message : action.expressions) {
        result->expressions.push_back(
          bind(message, LogicalType::VARCHAR, "Error Message"));
      }
      break;
    case MergeActionType::MERGE_DELETE:
    case MergeActionType::MERGE_DO_NOTHING:
      break;
  }
  return result;
}

BoundStatement Binder::Bind(MergeIntoStatement& statement) {
  return Bind(*statement.node);
}

BoundStatement Binder::BindNode(MergeQueryNode& node, bool inserts_checked) {
  const auto has_action = [&](auto matches) {
    return absl::c_any_of(node.actions, [&](const auto& group) {
      return absl::c_any_of(
        group.second, [&](const auto& action) { return matches(*action); });
    });
  };
  const bool deletes = has_action([](const MergeIntoAction& action) {
    return action.action_type == MergeActionType::MERGE_DELETE;
  });
  auto target_binder = CreateBinder(context, this);
  auto scan = target_binder->BindTarget(
    *node.target, TableRefUse::DML_TARGET,
    deletes ? AclMode::Delete : AclMode::NoRights);
  const auto target = target_binder->TargetOf(
    scan, *node.target, "Can only merge into base tables!");
  if (!sdb::connector::TriggersOf(target.relation).empty() &&
      !global_binder_state->trigger_expanded_tables.contains(
        std::get<sdb::catalog::LocalRelation>(target.relation)
          .object->header.oid)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("MERGE INTO is not supported on tables with triggers"));
  }

  auto source_binder = CreateBinder(context, this);
  auto source = source_binder->Bind(*node.source);
  std::vector<StarColumn> source_columns;
  if (has_action(ReadsWholeSource)) {
    for (const auto& table : source_binder->bind_context.GetBindingsList()) {
      NoteStar(*table);
    }
    source_columns =
      source_binder->bind_context.ColumnsOfStar(StarExpression{});
  }

  auto merge =
    std::make_unique<LogicalMergeInto>(target.relation, GenerateTableIndex());
  merge->return_chunk = !node.returning_list.empty();
  const auto& get = scan.plan->Cast<LogicalGet>();
  std::vector<std::unique_ptr<Expression>> projected;
  const MergeRows rows{
    .target = target,
    .get = get,
    .source = source_columns,
    .projection = GenerateTableIndex(),
    .projected = projected,
    .returns_rows = merge->return_chunk,
    .inserts_checked = inserts_checked,
  };
  const auto bind_actions = [&](Binder& binder,
                                MergeActionCondition condition) {
    const auto actions = node.actions.find(condition);
    if (actions == node.actions.end()) {
      return false;
    }
    auto& bound = merge->actions[condition];
    bound.reserve(actions->second.size());
    for (auto& action : actions->second) {
      if (condition == MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET &&
          (action->action_type == MergeActionType::MERGE_UPDATE ||
           action->action_type == MergeActionType::MERGE_DELETE)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("WHEN NOT MATCHED (BY TARGET) cannot be combined with UPDATE "
                  "or DELETE actions - as there is no corresponding row in the "
                  "target to update or delete.\nDid you mean to use WHEN "
                  "MATCHED or WHEN NOT MATCHED BY SOURCE?"));
      }
      bound.push_back(binder.BindMergeAction(*action, rows));
    }
    return true;
  };
  const bool keeps_target =
    bind_actions(*target_binder,
                 MergeActionCondition::WHEN_NOT_MATCHED_BY_SOURCE);
  const bool keeps_source =
    bind_actions(*source_binder,
                 MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET);

  JoinRef join{JoinRefType::REGULAR};
  join.type = JoinOf(keeps_source, keeps_target);
  join.left = std::make_unique<BoundRefWrapper>(std::move(source),
                                                std::move(source_binder));
  join.right = std::make_unique<BoundRefWrapper>(std::move(scan),
                                                 std::move(target_binder));
  join.condition = std::move(node.join_condition);
  if (!join.condition) {
    join.using_columns = std::move(node.using_columns);
  }
  auto root = Bind(join).plan;
  auto* joined = root.get();
  while (joined->children.size() == 1) {
    joined = joined->children[0].get();
  }
  SDB_ASSERT(joined->children.size() == 2);
  auto& read = joined->children[join.type == JoinType::RIGHT ? 1 : 0];

  bind_actions(*this, MergeActionCondition::WHEN_MATCHED);
  for (auto& value : projected) {
    PlanSubqueries(value, root);
  }

  if (keeps_target) {
    const auto known = read->GetColumnBindings();
    auto marked =
      LogicalProjection::CreateIdentity(GenerateTableIndex(), std::move(read));
    CorrelatedColumnBindingReplacer replacer;
    replacer.AddReplacements(known, marked->GetColumnBindings());
    replacer.stop_operator = *marked;
    auto marker = std::make_unique<BoundConstantExpression>(Value::INTEGER(42));
    marker->SetAlias("source_marker");
    const auto position =
      ColumnBinding::PushExpression(marked->expressions, std::move(marker));
    const ColumnBinding marker_binding{marked->table_index, position};
    read = std::move(marked);
    replacer.VisitOperator(*root);
    for (auto& value : projected) {
      replacer.VisitExpression(&value);
    }
    merge->source_marker = projected.size();
    projected.push_back(std::make_unique<BoundColumnRefExpression>(
      "source_marker", LogicalType::INTEGER, marker_binding));
  }
  if (deletes && merge->return_chunk) {
    merge->delete_return_columns = BindOldRow(target, get, projected);
  }
  merge->row_id_start = projected.size();
  BindRowId(get, projected);

  auto values = std::make_unique<LogicalProjection>(rows.projection,
                                                    std::move(projected));
  values->AddChild(std::move(root));
  EvaluateOnce(*values);
  merge->AddChild(std::move(values));
  if (node.returning_list.empty()) {
    return CountOf(std::move(merge));
  }
  virtual_column_map_t virtual_columns;
  virtual_columns.emplace(VIRTUAL_COLUMN_START,
                          TableColumn{"merge_action", LogicalType::VARCHAR});
  auto returned = target.RowColumns();
  auto result = BindReturning(std::move(node.returning_list),
                              WrittenRows(node, target, merge->table_index,
                                          returned, std::move(virtual_columns)));
  result.plan->AddChild(std::move(merge));
  return result;
}

}  // namespace duckdb
