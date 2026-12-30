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
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/trigger_type.hpp"
#include "server/parser/common_table_expression_info.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/info/write.hpp"
#include "server/parser/query_node/delete.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/query_node/merge.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/query_node/update.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/trigger.hpp"
#include "server/planner/operator/write.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/table_binding.hpp"
#include "server/session/settings/config.hpp"

namespace duckdb {
namespace {

using sdb::catalog::LocalRelation;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::TriggerDefinition;
using sdb::connector::RelationColumn;

bool Fires(TriggerFiring firing, ReplicationRole role) {
  switch (firing) {
    case TriggerFiring::ORIGIN:
      return role != ReplicationRole::REPLICA;
    case TriggerFiring::REPLICA:
      return role == ReplicationRole::REPLICA;
    case TriggerFiring::ALWAYS:
      return true;
    case TriggerFiring::DISABLED:
      return false;
  }
  SDB_UNREACHABLE();
}

bool AnyAction(const MergeQueryNode& merge,
               absl::FunctionRef<bool(const MergeIntoAction&)> matches) {
  return absl::c_any_of(merge.actions, [&](const auto& group) {
    return absl::c_any_of(group.second,
                          [&](const auto& action) { return matches(*action); });
  });
}

std::vector<TriggerEventType> EventsOf(const QueryNode& node) {
  using enum TriggerEventType;
  switch (node.type) {
    case QueryNodeType::INSERT_QUERY_NODE: {
      const auto* conflict =
        downCast<InsertQueryNode>(node).on_conflict_info.get();
      if (conflict && conflict->action_type != OnConflictAction::NOTHING) {
        return {INSERT_EVENT, UPDATE_EVENT};
      }
      return {INSERT_EVENT};
    }
    case QueryNodeType::UPDATE_QUERY_NODE:
      return {UPDATE_EVENT};
    case QueryNodeType::DELETE_QUERY_NODE:
      return {DELETE_EVENT};
    case QueryNodeType::MERGE_QUERY_NODE: {
      std::vector<TriggerEventType> events;
      const auto add = [&](TriggerEventType event, MergeActionType type) {
        if (AnyAction(downCast<MergeQueryNode>(node),
                      [&](const MergeIntoAction& action) {
                        return action.action_type == type;
                      })) {
          events.push_back(event);
        }
      };
      add(INSERT_EVENT, MergeActionType::MERGE_INSERT);
      add(UPDATE_EVENT, MergeActionType::MERGE_UPDATE);
      add(DELETE_EVENT, MergeActionType::MERGE_DELETE);
      return events;
    }
    default:
      return {};
  }
}

bool SetsColumn(const QueryNode& node, const WriteTarget& target, Oid column) {
  const auto is_in = [&](std::span<const Identifier> names) {
    return absl::c_any_of(names, [&](const Identifier& name) {
      const auto written = target.Find(name);
      return written && target.columns[*written].oid == column;
    });
  };
  switch (node.type) {
    case QueryNodeType::UPDATE_QUERY_NODE:
      return is_in(downCast<UpdateQueryNode>(node).set_info->columns);
    case QueryNodeType::INSERT_QUERY_NODE: {
      const auto& insert = downCast<InsertQueryNode>(node);
      if (const auto& set = insert.on_conflict_info->set_info) {
        return is_in(set->columns);
      }
      const bool is_key = absl::c_any_of(
        sdb::connector::KeysOf(target.relation), [&](const auto& key) {
          return absl::c_any_of(key.columns, [&](uint32_t part) {
            return target.columns[part].oid == column;
          });
        });
      return !is_key && (insert.columns.empty() || is_in(insert.columns));
    }
    case QueryNodeType::MERGE_QUERY_NODE:
      return AnyAction(
        downCast<MergeQueryNode>(node), [&](const MergeIntoAction& action) {
          return action.action_type == MergeActionType::MERGE_UPDATE &&
                 (!action.update_info || is_in(action.update_info->columns));
        });
    default:
      return false;
  }
}

template<typename Visitor>
decltype(auto) VisitWrite(QueryNode& node, Visitor&& visit) {
  switch (node.type) {
    case QueryNodeType::INSERT_QUERY_NODE:
      return visit(downCast<InsertQueryNode>(node));
    case QueryNodeType::UPDATE_QUERY_NODE:
      return visit(downCast<UpdateQueryNode>(node));
    case QueryNodeType::MERGE_QUERY_NODE:
      return visit(downCast<MergeQueryNode>(node));
    default:
      return visit(downCast<DeleteQueryNode>(node));
  }
}

auto& ReturningOf(QueryNode& node) {
  return VisitWrite(node,
                    [](auto& write) -> auto& { return write.returning_list; });
}

auto& ReturningNamesOf(QueryNode& node) {
  return VisitWrite(node,
                    [](auto& write) -> auto& { return write.returning_names; });
}

template<typename Node>
std::unique_ptr<QueryNode> Take(Node& node) {
  auto ctes = std::exchange(node.cte_map, {});
  auto taken = std::make_unique<Node>(std::move(node));
  node.cte_map = std::move(ctes);
  return taken;
}

std::unique_ptr<QueryNode> TakeWrite(QueryNode& node) {
  switch (node.type) {
    case QueryNodeType::INSERT_QUERY_NODE:
      return Take(downCast<InsertQueryNode>(node));
    case QueryNodeType::UPDATE_QUERY_NODE:
      return Take(downCast<UpdateQueryNode>(node));
    case QueryNodeType::MERGE_QUERY_NODE:
      return Take(downCast<MergeQueryNode>(node));
    default:
      return Take(downCast<DeleteQueryNode>(node));
  }
}

std::unique_ptr<SelectNode> SelectFrom(const Identifier& rows) {
  auto select = std::make_unique<SelectNode>();
  select->from_table = std::make_unique<BaseTableRef>(QualifiedName{rows});
  return select;
}

std::unique_ptr<ParsedExpression> CountOfRows() {
  return FunctionExpression::Builtin("count_star",
                                     std::vector<FunctionArgument>{},
                                     sdb::catalog::Kind::Aggregate);
}

std::unique_ptr<ParsedExpression> OldValue(const WriteTarget& target,
                                           uint32_t column) {
  const auto& known = target.columns[column];
  if (known.in_row != RelationColumn::kNotInRow) {
    return std::make_unique<ColumnRefExpression>(
      Identifier{absl::StrCat(kHiddenColumn, known.name)});
  }
  const auto& table = *target.Definition();
  auto value = SharedGeneratedExpression(table, table.columns[column]);
  ReplaceColumns(value, [&](Oid oid) {
    return OldValue(target, sdb::connector::PositionOf(table, oid));
  });
  return value;
}

CommonTableExpressionMap TransitionTables(const TriggerDefinition& trigger,
                                          const WriteTarget& target,
                                          const Identifier& written,
                                          const QueryNode& body,
                                          bool is_update) {
  CommonTableExpressionMap tables;
  if (trigger.new_table.empty() && trigger.old_table.empty()) {
    return tables;
  }
  const auto names = ListedNames(trigger.seen, target.columns, {});
  const auto add = [&](std::string_view name, bool is_old) {
    if (name.empty() || body.cte_map.map.contains(name)) {
      return;
    }
    auto rows = SelectFrom(written);
    for (uint32_t i = 0; i < target.columns.size(); ++i) {
      if (names.bound[i].StartsWith(kHiddenColumn)) {
        continue;
      }
      auto value = is_old ? OldValue(target, i)
                          : std::make_unique<ColumnRefExpression>(
                              Identifier{target.columns[i].name});
      value->SetAlias(names.bound[i]);
      rows->select_list.push_back(std::move(value));
    }
    if (rows->select_list.empty()) {
      rows->select_list.push_back(ConstantExpression::Null());
    }
    auto table = std::make_unique<CommonTableExpressionInfo>();
    table->query_node = std::move(rows);
    tables.map.try_emplace(Identifier{name}, std::move(table));
  };
  add(trigger.new_table, false);
  add(trigger.old_table, is_update);
  return tables;
}

std::unique_ptr<Binding> RowOf(const TriggerDefinition& trigger,
                               std::vector<RelationColumn> columns,
                               const SeenRelation& rows, TableIndex index) {
  const std::string_view name =
    trigger.events.front() == TriggerEventType::DELETE_EVENT ? "old" : "new";
  auto shown = ListedColumns(rows, std::move(columns), {}, true);
  auto row = std::make_unique<Binding>(BindingType::BASE, Identifier{name},
                                       std::move(shown.types),
                                       std::move(shown.names), index);
  row->given = std::move(shown.given);
  row->row_follows = true;
  row->renamed = std::move(shown.renamed);
  return row;
}

bool AnyOperator(const LogicalOperator& op,
                 absl::FunctionRef<bool(const LogicalOperator&)> matches) {
  StackDepth::Check();
  return matches(op) || absl::c_any_of(op.children, [&](const auto& child) {
           return AnyOperator(*child, matches);
         });
}

bool WritesTo(const LogicalOperator& op, Oid table) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_INSERT:
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE:
    case LogicalOperatorType::LOGICAL_MERGE_INTO: {
      const auto* written = std::get_if<LocalRelation>(
        &static_cast<const LogicalWrite&>(op).relation);
      return written && written->object->header.oid == table;
    }
    default:
      return false;
  }
}

}  // namespace

std::vector<const Object*> Binder::FiringTriggers(const QueryNode& node,
                                                  const WriteTarget& target) {
  std::vector<const Object*> firing;
  const auto triggers = sdb::connector::TriggersOf(target.relation);
  if (triggers.empty()) {
    return firing;
  }
  const auto table =
    std::get<LocalRelation>(target.relation).object->header.oid;
  const auto& expanded = global_binder_state->expanded_triggers;
  const auto known = expanded.find(table);
  const auto* created = global_binder_state->created;
  auto events = EventsOf(node);
  std::erase_if(events, [&](TriggerEventType event) {
    return (known != expanded.end() &&
            absl::c_linear_search(known->second, event)) ||
           (created && created->header.parent == table &&
            absl::c_linear_search(created->As<TriggerDefinition>().events,
                                  event));
  });
  const auto role = sdb::GetReplicationRole(context);
  const auto add = [&](TriggerTiming timing, TriggerEventType event) {
    for (const auto* trigger : triggers) {
      const auto& definition = trigger->As<TriggerDefinition>();
      if (definition.timing == timing &&
          absl::c_linear_search(definition.events, event) &&
          Fires(definition.firing, role) &&
          (definition.columns.empty() ||
           absl::c_any_of(definition.columns, [&](Oid column) {
             return SetsColumn(node, target, column);
           }))) {
        firing.push_back(trigger);
      }
    }
  };
  for (const auto event : events) {
    add(TriggerTiming::BEFORE, event);
  }
  for (const auto event : std::views::reverse(events)) {
    add(TriggerTiming::AFTER, event);
  }
  return firing;
}

std::optional<BoundStatement> Binder::TryExpandTriggers(
  QueryNode& node, const WriteTarget& target) {
  const auto* local = std::get_if<LocalRelation>(&target.relation);
  if (!local) {
    return std::nullopt;
  }
  const auto table = local->object->header.oid;
  const bool is_merge = node.type == QueryNodeType::MERGE_QUERY_NODE;
  if (const auto* created = global_binder_state->created;
      created && created->header.parent == table && !is_merge) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Recursive trigger chains are not yet supported (trigger cycle "
              "detected through trigger \"",
              created->header.name, "\" on table \"", target.name, "\")"));
  }
  const auto triggers = FiringTriggers(node, target);
  if (triggers.empty()) {
    return std::nullopt;
  }
  const bool per_row = absl::c_any_of(triggers, [](const Object* trigger) {
    return trigger->As<TriggerDefinition>().for_each == TriggerForEach::ROW;
  });
  const auto refuse = [](std::string_view what, std::string_view where) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(what, " is not yet supported ", where));
  };
  if (per_row) {
    constexpr std::string_view kRowTriggers =
      "on tables with FOR EACH ROW triggers";
    if (is_merge) {
      refuse("MERGE INTO", kRowTriggers);
    }
    if (node.type == QueryNodeType::INSERT_QUERY_NODE &&
        downCast<InsertQueryNode>(node).on_conflict_info) {
      refuse("ON CONFLICT", kRowTriggers);
    }
    if (!ReturningOf(node).empty()) {
      refuse("RETURNING", kRowTriggers);
    }
  }
  const bool mixes_rows = EventsOf(node).size() > 1;
  for (const auto* trigger : triggers) {
    const auto& definition = trigger->As<TriggerDefinition>();
    const bool reads_new = !definition.new_table.empty();
    const bool reads_old = !definition.old_table.empty();
    const bool loses_old =
      is_merge && reads_old &&
      absl::c_linear_search(definition.events, TriggerEventType::UPDATE_EVENT);
    if (loses_old || (mixes_rows && (reads_new || reads_old))) {
      refuse(is_merge ? "MERGE INTO" : "ON CONFLICT DO UPDATE",
             absl::StrCat("with REFERENCING ",
                          loses_old || !reads_new ? "OLD" : "NEW",
                          " TABLE AS triggers"));
    }
  }
  auto& expanded = global_binder_state->expanded_triggers;
  const auto outer = expanded[table];
  expanded[table].append_range(EventsOf(node));
  auto result = per_row ? ExpandRowTriggers(node, target, triggers)
                        : ExpandTriggers(node, target, triggers);
  expanded[table] = outer;
  return result;
}

BoundStatement Binder::BindTriggerChain(SelectNode& chain, QueryNode& write,
                                        TriggerBase base) {
  ReturningOf(write).push_back(std::make_unique<StarExpression>());
  auto& bases = global_binder_state->trigger_bases;
  bases.emplace(&write, std::move(base));
  auto result = Bind(chain);
  bases.erase(&write);
  return result;
}

BoundStatement Binder::ExpandTriggers(QueryNode& node,
                                      const WriteTarget& target,
                                      std::span<const Object* const> triggers) {
  const bool is_update = node.type == QueryNodeType::UPDATE_QUERY_NODE;
  TriggerBase base{
    .old_row = is_update && absl::c_any_of(triggers, [](const Object* trigger) {
                 return !trigger->As<TriggerDefinition>().old_table.empty();
               })};
  BoundStatement result;
  auto returning = std::exchange(ReturningOf(node), {});
  const auto index = GenerateTableIndex();
  std::vector<std::unique_ptr<ParsedExpression>> written_columns;
  if (!returning.empty()) {
    std::vector<ColumnIndex> returned;
    returned.reserve(target.columns.size());
    for (size_t i = 0; i < target.columns.size(); ++i) {
      returned.emplace_back(i);
    }
    const auto virtual_columns =
      WrittenRows(node, target, index, returned)->virtual_columns;
    result = BindReturning(
      {std::exchange(ReturningNamesOf(node), {}), std::move(returning)},
      {.node = node, .target = target, .index = index, .columns = returned});
    written_columns.reserve(returned.size());
    for (const auto& column : target.columns) {
      written_columns.push_back(
        std::make_unique<ColumnRefExpression>(Identifier{column.name}));
    }
    for (auto i = target.columns.size(); i < returned.size(); ++i) {
      const auto id = returned[i].GetPrimaryIndex();
      base.virtual_columns.push_back(id);
      written_columns.push_back(std::make_unique<ColumnRefExpression>(
        Identifier{absl::StrCat(kHiddenColumn, virtual_columns.at(id).name)}));
    }
  }

  const auto name = [&](std::string_view what) {
    return Identifier{
      absl::StrCat("sdb_trigger_", what, "_", GenerateTableIndex().index)};
  };
  const auto written = name("rows");
  auto chain = SelectFrom(written);
  if (result.plan) {
    chain->select_list = std::move(written_columns);
  } else {
    chain->select_list.push_back(CountOfRows());
  }
  auto& ctes = chain->cte_map.map;
  const auto add_bodies = [&](TriggerTiming timing) {
    for (const auto* trigger : triggers) {
      const auto& definition = trigger->As<TriggerDefinition>();
      if (definition.timing != timing) {
        continue;
      }
      auto body = std::make_unique<CommonTableExpressionInfo>();
      body->query_node = definition.body->Copy();
      body->query_node->cte_map.PutFirst(TransitionTables(
        definition, target, written, *body->query_node, is_update));
      body->is_trigger_generated = true;
      body->trigger = trigger;
      ctes.try_emplace(name("body"), std::move(body));
    }
  };
  add_bodies(TriggerTiming::BEFORE);
  auto rows = std::make_unique<CommonTableExpressionInfo>();
  rows->query_node = TakeWrite(node);
  rows->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
  rows->is_trigger_generated = true;
  auto& write = *rows->query_node;
  ctes.try_emplace(written, std::move(rows));
  add_bodies(TriggerTiming::AFTER);

  auto bound = BindTriggerChain(*chain, write, std::move(base));
  if (!result.plan) {
    return CountOf(std::move(bound.plan));
  }
  const auto output = bound.plan->GetColumnBindings().front().table_index;
  for (auto& value : result.plan->expressions) {
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      value,
      [&](BoundColumnRefExpression& reference, std::unique_ptr<Expression>&) {
        auto& binding = reference.BindingMutable();
        if (binding.table_index == index) {
          binding.table_index = output;
        }
      });
  }
  result.plan->AddChild(std::move(bound.plan));
  return result;
}

BoundStatement Binder::BindRowTrigger(const Object& trigger, QueryNode& body,
                                      std::unique_ptr<Binding> row,
                                      CorrelatedColumns& correlated) {
  const auto outside = CreateBinder(context, this);
  outside->bind_context.AddBinding(std::move(row));
  ExpressionBinder scope{*outside, context};
  outside->HideScopes();
  outside->PushScope(scope);
  const auto binder = CreateBinder(context, outside);
  binder->EnterTrigger(trigger);
  auto result = InBody(trigger, [&] { return binder->Bind(body); });
  outside->PopScope();
  correlated = std::move(binder->correlated_columns);

  const auto refuse = [&](int code, std::string_view why) {
    THROW_SQL_ERROR(
      ERR_CODE(code),
      ERR_MSG("FOR EACH ROW trigger \"", trigger.header.name, "\" on table \"",
              View().Get(trigger.header.parent).header.name, "\" ", why));
  };
  if (correlated.empty()) {
    refuse(ERRCODE_INVALID_OBJECT_DEFINITION,
           "must reference at least one NEW or OLD column in the trigger body "
           "(use FOR EACH STATEMENT if row data is not needed)");
  }
  if (AnyOperator(*result.plan, [&](const LogicalOperator& op) {
        return WritesTo(op, trigger.header.parent);
      })) {
    refuse(ERRCODE_FEATURE_NOT_SUPPORTED,
           "writes to the trigger table (self-referential triggers are not "
           "supported)");
  }
  if (AnyOperator(*result.plan, [](const LogicalOperator& op) {
        return op.type == LogicalOperatorType::LOGICAL_MERGE_INTO;
      })) {
    refuse(ERRCODE_FEATURE_NOT_SUPPORTED,
           "writes with MERGE INTO or ON CONFLICT DO UPDATE (not yet supported "
           "in row triggers)");
  }
  if (AnyOperator(*result.plan, [](const LogicalOperator& op) {
        return op.type == LogicalOperatorType::LOGICAL_TRIGGER;
      })) {
    refuse(ERRCODE_FEATURE_NOT_SUPPORTED,
           "writes to a table that has its own FOR EACH ROW trigger (cascading "
           "row triggers are not yet supported)");
  }
  return result;
}

void Binder::BindTrigger(const Object& trigger, QueryNode& body,
                         const SeenRelation& rows, uint32_t node) {
  const auto& definition = trigger.As<TriggerDefinition>();
  const auto& table = View().Get(trigger.header.parent);
  if (definition.for_each == TriggerForEach::ROW) {
    const auto columns = sdb::connector::ColumnsOf(
      context, LocalRelation{
                 .version = &View().VersionOf(table.header.oid),
                 .object = &table,
               });
    auto row = RowOf(definition, columns, rows, GenerateTableIndex());
    row->node = node;
    row->sources.reserve(columns.size());
    for (uint32_t i = 0; i < columns.size(); ++i) {
      row->sources.push_back(
        {.column = columns[i].oid, .node = node, .position = i});
    }
    CorrelatedColumns correlated;
    BindRowTrigger(trigger, body, std::move(row), correlated);
    return;
  }
  CommonTableExpressionMap tables;
  for (const auto* name : {&definition.new_table, &definition.old_table}) {
    if (name->empty() || body.cte_map.map.contains(*name)) {
      continue;
    }
    auto select = SelectFrom(Identifier{table.header.name});
    select->select_list.push_back(std::make_unique<StarExpression>());
    auto& from = downCast<BaseTableRef>(*select->from_table);
    from.reference.oid = table.header.oid;
    from.seen = rows;
    auto transition = std::make_unique<CommonTableExpressionInfo>();
    transition->query_node = std::move(select);
    transition->rows_of = node;
    tables.map.try_emplace(Identifier{*name}, std::move(transition));
  }
  body.cte_map.PutFirst(std::move(tables));
  EnterTrigger(trigger);
  Bind(body);
}

BoundStatement Binder::ExpandRowTriggers(
  QueryNode& node, const WriteTarget& target,
  std::span<const Object* const> triggers) {
  const Identifier written{
    absl::StrCat("sdb_trigger_rows_", GenerateTableIndex().index)};
  auto rows = std::make_unique<CommonTableExpressionInfo>();
  rows->query_node = TakeWrite(node);
  rows->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
  rows->is_trigger_generated = true;
  auto& write = *rows->query_node;
  auto chain = SelectFrom(written);
  chain->select_list.push_back(CountOfRows());
  chain->cte_map.map.try_emplace(written, std::move(rows));
  auto bound = BindTriggerChain(*chain, write, {});
  auto& known = downCast<LogicalMaterializedCTE>(*bound.plan);

  const auto types = TypesOf(target.columns);
  const auto index = GenerateTableIndex();
  std::unique_ptr<LogicalOperator> plan = LogicalProjection::CreateIdentity(
    index,
    std::make_unique<LogicalCTERef>(GenerateTableIndex(), known.table_index,
                                    types, NamesOfNow(target.columns).bound));
  plan->ResolveOperatorTypes();
  for (const auto* trigger : triggers) {
    const auto& definition = trigger->As<TriggerDefinition>();
    CorrelatedColumns correlated;
    const auto body = definition.body->Copy();
    auto fired = BindRowTrigger(
      *trigger, *body,
      RowOf(definition, target.columns, definition.seen, index), correlated);
    auto firing = std::make_unique<LogicalTrigger>(std::move(correlated));
    firing->AddChild(std::move(plan));
    firing->AddChild(std::move(fired.plan));
    firing->ResolveOperatorTypes();
    plan = std::move(firing);
  }
  known.children[1] = std::make_unique<LogicalMaterializedCTE>(
    Identifier{absl::StrCat(written, "_fired")}, GenerateTableIndex(),
    types.size(), std::move(plan), std::move(known.children[1]),
    CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
  bound.plan->ResolveOperatorTypes();
  return CountOf(std::move(bound.plan));
}

}  // namespace duckdb
