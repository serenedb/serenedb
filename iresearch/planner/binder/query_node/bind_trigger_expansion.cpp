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
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/definition.h"
#include "catalog/plan_uses.h"
#include "connector/relation_plan.hpp"
#include "iresearch/common/enums/trigger_type.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/common_table_expression_info.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/parsed_data/write_info.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/body_error.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_trigger.hpp"
#include "iresearch/planner/operator/logical_write.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/system_compiler.hpp"
#include "query/config.h"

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

bool SetsColumn(const QueryNode& node, const WriteTarget& target, Oid column) {
  return absl::c_any_of(
    node.Cast<UpdateQueryNode>().set_info->columns,
    [&](const Identifier& name) {
      const auto written = target.Find(name);
      return written && target.columns[*written].oid == column;
    });
}

auto& ReturningOf(QueryNode& node) {
  switch (node.type) {
    case QueryNodeType::INSERT_QUERY_NODE:
      return node.Cast<InsertQueryNode>().returning_list;
    case QueryNodeType::UPDATE_QUERY_NODE:
      return node.Cast<UpdateQueryNode>().returning_list;
    default:
      return node.Cast<DeleteQueryNode>().returning_list;
  }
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
      return Take(node.Cast<InsertQueryNode>());
    case QueryNodeType::UPDATE_QUERY_NODE:
      return Take(node.Cast<UpdateQueryNode>());
    default:
      return Take(node.Cast<DeleteQueryNode>());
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
    const auto used = absl::c_find_if(
      target.columns,
      [&](const RelationColumn& other) { return other.oid == oid; });
    return OldValue(target,
                    static_cast<uint32_t>(used - target.columns.begin()));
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
  const auto add = [&](const std::string& name, bool is_old) {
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
                               std::span<const RelationColumn> columns,
                               const SeenRelation& rows, TableIndex index) {
  const std::string_view name =
    trigger.events.front() == TriggerEventType::DELETE_EVENT ? "old" : "new";
  auto row = std::make_unique<Binding>(BindingType::BASE, Identifier{name},
                                       TypesOf(columns),
                                       ListedNames(rows, columns, {}), index);
  row->star_is_list = true;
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
                                                  const WriteTarget& target,
                                                  TriggerEventType event) {
  auto triggers = sdb::connector::TriggersOf(target.relation);
  if (triggers.empty()) {
    return triggers;
  }
  if (context.uses) {
    for (const auto* trigger : triggers) {
      context.uses->NoteObject(*trigger);
    }
  }
  const auto role = sdb::GetReplicationRole(context);
  std::erase_if(triggers, [&](const Object* trigger) {
    const auto& definition = trigger->As<TriggerDefinition>();
    return !absl::c_linear_search(definition.events, event) ||
           !Fires(definition.firing, role) ||
           (!definition.columns.empty() &&
            absl::c_none_of(definition.columns, [&](Oid column) {
              return SetsColumn(node, target, column);
            }));
  });
  return triggers;
}

std::optional<BoundStatement> Binder::TryExpandTriggers(
  QueryNode& node, const WriteTarget& target, TriggerEventType event) {
  const auto* local = std::get_if<LocalRelation>(&target.relation);
  if (!local) {
    return std::nullopt;
  }
  const auto table = local->object->header.oid;
  if (const auto* created = global_binder_state->created;
      created && created->header.parent == table) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Recursive trigger chains are not yet supported (trigger cycle "
              "detected through trigger \"",
              created->header.name, "\" on table \"", target.name, "\")"));
  }
  auto& expanded = global_binder_state->trigger_expanded_tables;
  if (expanded.contains(table)) {
    return std::nullopt;
  }
  const auto triggers = FiringTriggers(node, target, event);
  if (triggers.empty()) {
    return std::nullopt;
  }
  const bool per_row =
    triggers.front()->As<TriggerDefinition>().for_each == TriggerForEach::ROW;
  const auto* conflict = event == TriggerEventType::INSERT_EVENT
                           ? node.Cast<InsertQueryNode>().on_conflict_info.get()
                           : nullptr;
  const auto refuse = [](std::string_view what) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG(what));
  };
  if (per_row && conflict) {
    refuse(
      "ON CONFLICT is not yet supported on tables with FOR EACH ROW triggers");
  }
  if (per_row && !ReturningOf(node).empty()) {
    refuse(
      "RETURNING is not yet supported on tables with FOR EACH ROW triggers");
  }
  if (conflict && conflict->action_type != OnConflictAction::NOTHING &&
      absl::c_any_of(triggers, [](const Object* trigger) {
        return !trigger->As<TriggerDefinition>().new_table.empty();
      })) {
    refuse(
      "ON CONFLICT DO UPDATE is not yet supported with REFERENCING NEW TABLE "
      "AS triggers");
  }
  expanded.insert(table);
  auto result = per_row ? ExpandRowTriggers(node, target, triggers)
                        : ExpandTriggers(node, target, triggers);
  expanded.erase(table);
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
  if (!returning.empty()) {
    std::vector<ColumnIndex> returned;
    returned.reserve(target.columns.size());
    for (size_t i = 0; i < target.columns.size(); ++i) {
      returned.emplace_back(i);
    }
    result = BindReturning(
      std::move(returning),
      WrittenRows(node, target, index, returned,
                  node.type == QueryNodeType::DELETE_QUERY_NODE
                    ? sdb::connector::VirtualColumnsOf(target.relation)
                    : virtual_column_map_t{}));
    for (auto i = target.columns.size(); i < returned.size(); ++i) {
      base.virtual_columns.push_back(returned[i].GetPrimaryIndex());
    }
  }

  const auto name = [&](std::string_view what) {
    return Identifier{
      absl::StrCat("sdb_trigger_", what, "_", GenerateTableIndex().index)};
  };
  const auto written = name("rows");
  auto chain = SelectFrom(written);
  chain->select_list.push_back(
    result.plan ? std::make_unique<StarExpression>() : CountOfRows());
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
  outside->PushScope(scope);
  const auto binder = CreateBinder(context, outside);
  binder->EnterTrigger(trigger);
  auto result = InBody(trigger, [&] { return binder->Bind(body); });
  outside->PopScope();
  correlated = std::move(binder->correlated_columns);

  const auto refuse = [&](int code, std::string_view why) {
    THROW_SQL_ERROR(ERR_CODE(code),
                    ERR_MSG("FOR EACH ROW trigger \"", trigger.header.name,
                            "\" on table \"",
                            View().Get(trigger.header.parent).header.name,
                            "\" ", why));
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
    auto& from = select->from_table->Cast<BaseTableRef>();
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
  auto& known = bound.plan->Cast<LogicalMaterializedCTE>();

  const auto types = TypesOf(target.columns);
  const auto index = GenerateTableIndex();
  std::unique_ptr<LogicalOperator> plan = LogicalProjection::CreateIdentity(
    index, std::make_unique<LogicalCTERef>(GenerateTableIndex(),
                                           known.table_index, types,
                                           NamesOfNow(target.columns).bound));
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
