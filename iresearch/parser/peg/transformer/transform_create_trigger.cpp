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

#include "iresearch/parser/parsed_data/create_trigger_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

std::unique_ptr<QueryNode> BodyOf(SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::INSERT_STATEMENT:
      return std::move(statement.Cast<InsertStatement>().node);
    case StatementType::UPDATE_STATEMENT:
      return std::move(statement.Cast<UpdateStatement>().node);
    case StatementType::DELETE_STATEMENT:
      return std::move(statement.Cast<DeleteStatement>().node);
    default:
      return std::move(statement.Cast<MergeIntoStatement>().node);
  }
}

void Take(Identifier& table, const Identifier& given, std::string_view what) {
  if (given.empty()) {
    return;
  }
  if (!table.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG(what, " TABLE cannot be specified multiple times "
                                  "in REFERENCING clause"));
  }
  table = given;
}

}  // namespace

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateTriggerStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_not_exists,
  const Identifier& name, const TriggerTiming& timing,
  const TriggerEventClause& event, std::unique_ptr<BaseTableRef> table,
  const std::optional<TransitionTables>& transition_tables,
  const std::optional<TriggerForEach>& for_each,
  std::unique_ptr<SQLStatement> body) {
  auto info = std::make_unique<CreateTriggerInfo>();
  info->name = name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  info->table = table->GetQualifiedName();
  info->timing = timing;
  info->event = event.event;
  info->columns = event.columns;
  if (transition_tables) {
    info->new_table = transition_tables->new_table;
    info->old_table = transition_tables->old_table;
  }
  info->for_each = for_each.value_or(TriggerForEach::STATEMENT);
  info->body = BodyOf(*body);
  return info;
}

Identifier PEGTransformerFactory::TransformTriggerName(
  PEGTransformer& transformer, const Identifier& name) {
  return name;
}

TriggerTiming PEGTransformerFactory::TransformTriggerBefore(
  PEGTransformer& transformer) {
  return TriggerTiming::BEFORE;
}

TriggerTiming PEGTransformerFactory::TransformTriggerAfter(
  PEGTransformer& transformer) {
  return TriggerTiming::AFTER;
}

TriggerTiming PEGTransformerFactory::TransformTriggerInsteadOf(
  PEGTransformer& transformer) {
  return TriggerTiming::INSTEAD_OF;
}

TriggerEventClause PEGTransformerFactory::TransformTriggerEventInsert(
  PEGTransformer& transformer) {
  return {.event = TriggerEventType::INSERT_EVENT};
}

TriggerEventClause PEGTransformerFactory::TransformTriggerEventDelete(
  PEGTransformer& transformer) {
  return {.event = TriggerEventType::DELETE_EVENT};
}

TriggerEventClause PEGTransformerFactory::TransformTriggerEventUpdate(
  PEGTransformer& transformer) {
  return {.event = TriggerEventType::UPDATE_EVENT};
}

TriggerEventClause PEGTransformerFactory::TransformTriggerEventUpdateOf(
  PEGTransformer& transformer, const std::vector<std::string>& columns) {
  return {.event = TriggerEventType::UPDATE_EVENT,
          .columns = StringsToIdentifiers(columns)};
}

std::vector<std::string> PEGTransformerFactory::TransformTriggerColumnList(
  PEGTransformer& transformer, const std::vector<Identifier>& columns) {
  return IdentifiersToStrings(columns);
}

TransitionTables PEGTransformerFactory::TransformReferencingNewTableAs(
  PEGTransformer& transformer, const Identifier& name) {
  return {.new_table = name};
}

TransitionTables PEGTransformerFactory::TransformReferencingOldTableAs(
  PEGTransformer& transformer, const Identifier& name) {
  return {.old_table = name};
}

TransitionTables PEGTransformerFactory::TransformReferencingClause(
  PEGTransformer& transformer, const TransitionTables& first,
  const std::optional<TransitionTables>& second) {
  auto tables = first;
  if (second) {
    Take(tables.new_table, second->new_table, "NEW");
    Take(tables.old_table, second->old_table, "OLD");
    if (tables.new_table == tables.old_table) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG("REFERENCING aliases must be distinct"));
    }
  }
  return tables;
}

TriggerForEach PEGTransformerFactory::TransformForEachRow(
  PEGTransformer& transformer) {
  return TriggerForEach::ROW;
}

TriggerForEach PEGTransformerFactory::TransformForEachStatement(
  PEGTransformer& transformer) {
  return TriggerForEach::STATEMENT;
}

}  // namespace duckdb
