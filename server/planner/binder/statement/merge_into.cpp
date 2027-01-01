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

#include "server/parser/statement/merge_into.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/info/write.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/query_node/merge.hpp"
#include "server/parser/tableref/bound_ref_wrapper.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression_binder/insert.hpp"
#include "server/planner/expression_binder/projection.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/merge_into.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

struct MergeValues {
  BoundMergeIntoAction& action;
  TableIndex row;
  std::vector<std::unique_ptr<Expression>> assigned;
};

struct MergeRows {
  const WriteTarget& target;
  const LogicalGet& get;
  std::span<const StarColumn> source;
  TableIndex projection;
  std::vector<std::unique_ptr<Expression>>& projected;
  column_binding_map_t<ProjectionIndex>& read;
  std::vector<MergeValues>& values;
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

std::vector<std::unique_ptr<ParsedExpression>> AsWritten(
  BindContext& names, std::span<const StarColumn> source) {
  std::vector<std::unique_ptr<ParsedExpression>> written;
  written.reserve(source.size());
  for (const auto& column : source) {
    auto& value = written.emplace_back(column.expression->Copy());
    const bool is_column =
      value->GetExpressionType() == ExpressionType::COLUMN_REF;
    ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
      *value, [&](ColumnRefExpression& reference) {
        auto& parts = reference.ColumnNamesMutable();
        auto name = std::move(parts.back());
        parts.pop_back();
        const auto table =
          names.GetBinding(QualifiedNameView{parts}, {.name = name});
        SDB_ASSERT(table);
        parts = {table->KnownAs().name, std::move(name)};
        reference.column = is_column ? column.source.column : 0;
        reference.resolved = false;
      });
  }
  return written;
}

bool Contains(const LogicalOperator& plan, const LogicalOperator& searched) {
  return LogicalOperatorVisitor::AnyOperator(
    plan, [&](const LogicalOperator& op) { return &op == &searched; });
}

struct MergeJoin {
  LogicalOperator* join = nullptr;
  size_t source_side = 0;
};

MergeJoin JoinBetween(LogicalOperator& plan, const LogicalOperator& source,
                      const LogicalOperator& target) {
  if (plan.children.size() == 2) {
    for (const size_t side : {0, 1}) {
      if (Contains(*plan.children[side], source) &&
          Contains(*plan.children[1 - side], target)) {
        return {.join = &plan, .source_side = side};
      }
    }
  }
  for (const auto& child : plan.children) {
    const auto found = JoinBetween(*child, source, target);
    if (found.join) {
      return found;
    }
  }
  return {};
}

void PlaceAssigned(MergeValues& values) {
  auto& [action, row, assigned] = values;
  if (assigned.empty()) {
    return;
  }
  irs::containers::FlatHashMap<idx_t, idx_t> places;
  places.reserve(action.expressions.size());
  for (idx_t place = 0; place < action.expressions.size(); ++place) {
    auto& value = action.expressions[place];
    if (value->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
      const auto position =
        downCast<BoundColumnRefExpression>(*value).Binding().column_index;
      places.emplace(position.GetIndex(), place);
      value = std::move(assigned[position.GetIndex()]);
    }
  }
  for (auto& value : action.expressions) {
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      value, [&](BoundColumnRefExpression& reference,
                 std::unique_ptr<Expression>& used) {
        if (reference.Binding().table_index != row) {
          return;
        }
        const auto position = reference.Binding().column_index.GetIndex();
        if (const auto known = places.find(position); known != places.end()) {
          used = std::make_unique<BoundColumnRefExpression>(
            reference.GetReturnType(),
            ColumnBinding{row, ProjectionIndex{known->second}});
        } else {
          used = assigned[position]->Copy();
        }
      });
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
      const auto writable = target.Writable();
      if (rows.source.size() != writable.size()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("Data provided for UPDATE did not match column count in "
                  "table - expected ",
                  writable.size(), " columns but got ", rows.source.size()));
      }
      set.columns.reserve(writable.size());
      for (const auto column : writable) {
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
  std::vector<std::unique_ptr<Expression>> values;
  AssignedValues assigned{
    .projection = GenerateTableIndex(),
    .projected = values,
    .columns = result.columns,
    .values = result.expressions,
  };
  BindAssignments(*action.update_info, target, rows.get, nullptr, assigned);
  result.update_column_count = result.columns.size();
  RequireIndexCalls(target, result.columns);
  result.update_is_del_and_insert =
    BindUpdatedRow(target, rows.get, rows.returns_rows, assigned);
  rows.values.push_back({.action = result,
                         .row = assigned.projection,
                         .assigned = std::move(values)});
}

void Binder::BindMergeInsert(MergeIntoAction& action, const MergeRows& rows,
                             BoundMergeIntoAction& result) {
  const auto& target = rows.target;
  target.RequireStoredColumn();
  RequireIndexCalls(target, nullptr);
  const auto row_index = GenerateTableIndex();
  rows.values.push_back({.action = result, .row = row_index});
  if (rows.inserts_checked && !target.source) {
    SDB_ASSERT(rows.source.size() == target.rows.size());
    result.expressions.reserve(rows.source.size());
    for (const auto& column : rows.source) {
      auto value = column.expression->Copy();
      result.expressions.push_back(InsertBinder{*this, context}.Bind(value));
    }
    return;
  }
  if (action.column_order == InsertColumnOrder::INSERT_BY_NAME) {
    SDB_ASSERT(action.insert_columns.empty());
    action.insert_columns.reserve(rows.source.size());
    for (const auto& column : rows.source) {
      action.insert_columns.push_back(column.source.name);
    }
  }
  const bool whole_source =
    action.expressions.empty() && !action.default_values;
  if (whole_source) {
    action.expressions.reserve(rows.source.size());
    for (const auto& column : rows.source) {
      action.expressions.push_back(column.expression->Copy());
    }
  }
  const auto columns = [&] -> std::vector<uint32_t> {
    if (!action.insert_columns.empty()) {
      return BindInsertColumns(target, action.insert_columns);
    }
    if (action.default_values) {
      return {};
    }
    if (whole_source && rows.inserts_checked) {
      if (auto recorder = GetRecorder()) {
        recorder->Star(target.node);
      }
      SDB_ASSERT(rows.source.size() == target.rows.size());
      return target.rows;
    }
    if (const auto given = action.expressions.size(),
        writable = target.Writable().size();
        whole_source && given != writable && given != target.listed.size()) {
      target.RefuseValues(writable, given);
    }
    return ColumnsOfValues(
      target, action.expressions.size(), [&](size_t value) {
        return action.expressions[value]->GetExpressionType() ==
               ExpressionType::VALUE_DEFAULT;
      });
  }();
  CheckInsertCount(target, columns.size(), action.expressions.size());
  auto indexes = IndexesOf(target, columns);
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
        target.RefuseInsert(column);
      }
      continue;
    }
    if (is_default || (!rows.inserts_checked &&
                       target.KeepsOwnValue(column, action.overriding))) {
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
    given[i] = binder.Bind(expression);
  }
  result.expressions = BindInsertedRow(
    target, indexes, [&](idx_t position) { return std::move(given[position]); },
    result.columns);
  BindGeneratedColumns(target, row_index, result.expressions);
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

void Binder::PlanMergeValues(MergeValues& values, const MergeRows& rows,
                             std::unique_ptr<LogicalOperator>& root) {
  auto& [action, row, assigned] = values;
  for (auto& value : assigned) {
    PlanSubqueries(value, root);
  }
  PlaceAssigned(values);
  for (auto& value : action.expressions) {
    PlanSubqueries(value, root);
  }
  action.shared_index = GenerateTableIndex();
  action.shared = TakeShared(row, action.shared_index, action.expressions);
  for (auto& value :
       action.shared.empty() ? action.expressions : action.shared) {
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      value, [&](BoundColumnRefExpression& reference,
                 std::unique_ptr<Expression>& used) {
        const auto [known, is_new] =
          rows.read.try_emplace(reference.Binding(), rows.projected.size());
        if (is_new) {
          rows.projected.push_back(reference.Copy());
        }
        used = std::make_unique<BoundColumnRefExpression>(
          reference.GetAlias(), reference.GetReturnType(),
          ColumnBinding{rows.projection, known->second});
      });
  }
}

BoundStatement Binder::Bind(MergeIntoStatement& statement) {
  return Bind(*statement.node);
}

BoundStatement Binder::BindNode(MergeQueryNode& node,
                                const sdb::search::ConflictTarget* upserted) {
  const bool inserts_checked = upserted != nullptr;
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
  auto scan =
    target_binder->BindTarget(*node.target, TableRefUse::DML_TARGET,
                              deletes ? AclMode::Delete : AclMode::NoRights);
  const auto target = target_binder->TargetOf(scan, *node.target, "merge into");
  if (!inserts_checked) {
    if (auto expanded = TryExpandTriggers(node, target)) {
      return std::move(*expanded);
    }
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
  if (has_action([](const MergeIntoAction& action) {
        return action.column_order == InsertColumnOrder::INSERT_BY_NAME;
      })) {
    std::vector<Identifier> names;
    names.reserve(source_columns.size());
    for (auto& column : source_columns) {
      names.push_back(std::move(column.source.name));
    }
    names = SpellLike(target.names.bound, std::move(names));
    if (auto recorder = GetRecorder(); recorder && !inserts_checked) {
      recorder->MergeColumns(
        target.node, names,
        AsWritten(source_binder->bind_context, source_columns));
    }
    for (size_t i = 0; i < names.size(); ++i) {
      source_columns[i].source.name = std::move(names[i]);
    }
  }

  auto merge = std::make_unique<LogicalMergeInto>(
    target.relation, GetRunScope(), GenerateTableIndex());
  scope->writes.push_back(merge->table_index);
  merge->return_chunk = !node.returning_list.empty();
  if (upserted) {
    merge->conflict_target = *upserted;
  }
  const auto& get = downCast<LogicalGet>(*scan.plan);
  std::vector<std::unique_ptr<Expression>> projected;
  column_binding_map_t<ProjectionIndex> read;
  std::vector<MergeValues> values;
  const MergeRows rows{
    .target = target,
    .get = get,
    .source = source_columns,
    .projection = GenerateTableIndex(),
    .projected = projected,
    .read = read,
    .values = values,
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
  const bool keeps_target = bind_actions(
    *target_binder, MergeActionCondition::WHEN_NOT_MATCHED_BY_SOURCE);
  const bool keeps_source = bind_actions(
    *source_binder, MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET);

  const auto& source_plan = *source.plan;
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
  const auto [joined, source_side] = JoinBetween(*root, source_plan, get);
  SDB_ENSURE(joined, "the join of MERGE has no source or no target");

  bind_actions(*this, MergeActionCondition::WHEN_MATCHED);
  for (auto& value : projected) {
    PlanSubqueries(value, root);
  }
  for (auto& of_action : values) {
    PlanMergeValues(of_action, rows, root);
  }

  const auto mark = [&](std::unique_ptr<LogicalOperator>& side,
                        std::string_view name) {
    const auto known = side->GetColumnBindings();
    auto marked =
      LogicalProjection::CreateIdentity(GenerateTableIndex(), std::move(side));
    CorrelatedColumnBindingReplacer replacer;
    replacer.AddReplacements(known, marked->GetColumnBindings());
    replacer.stop_operator = *marked;
    auto marker = std::make_unique<BoundConstantExpression>(Value::INTEGER(42));
    marker->SetAlias(name);
    const auto position =
      ColumnBinding::PushExpression(marked->expressions, std::move(marker));
    const ColumnBinding marker_binding{marked->table_index, position};
    side = std::move(marked);
    replacer.VisitOperator(*root);
    for (auto& value : projected) {
      replacer.VisitExpression(&value);
    }
    projected.push_back(std::make_unique<BoundColumnRefExpression>(
      name, LogicalType::INTEGER, marker_binding));
  };
  if (deletes && merge->return_chunk) {
    merge->delete_return_columns = BindOldRow(target, get, projected);
  }
  std::vector<std::unique_ptr<Expression>> row_id;
  BindRowId(get, row_id);
  const auto index = merge->table_index;
  BoundStatement result;
  if (merge->return_chunk) {
    const bool for_triggers =
      global_binder_state->trigger_bases.contains(&node);
    auto returned = target.RowColumns();
    result = BindReturning(
      {std::move(node.returning_names), std::move(node.returning_list)},
      {
        .node = node,
        .target = target,
        .index = index,
        .columns = returned,
        .scan = for_triggers ? nullptr : &get,
        .joined = !for_triggers && !inserts_checked,
      });
    ReturnVirtual(node, target, index, returned, result);
    merge->passed_start = projected.size();
    absl::c_move(PassColumns(*merge, result), std::back_inserter(projected));
  }
  if (keeps_target) {
    merge->source_marker = projected.size();
    mark(joined->children[source_side], "source_marker");
  }
  merge->row_id_start = projected.size();
  absl::c_move(row_id, std::back_inserter(projected));
  if (row_id.empty()) {
    mark(joined->children[1 - source_side], "target_marker");
  }

  auto joined_rows =
    std::make_unique<LogicalProjection>(rows.projection, std::move(projected));
  joined_rows->AddChild(std::move(root));
  merge->AddChild(std::move(joined_rows));
  if (!result.plan) {
    return CountOf(std::move(merge));
  }
  ReturnFrom(std::move(merge), result);
  return result;
}

}  // namespace duckdb
