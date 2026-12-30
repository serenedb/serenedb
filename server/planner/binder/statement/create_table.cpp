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
#include <absl/strings/str_cat.h>

#include <memory>
#include <ranges>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/parser/statement/create.hpp"
#include "server/planner/bind_context.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/binder/statement/table_builder.hpp"
#include "server/planner/operator/fill_table.hpp"

namespace duckdb {

using sdb::catalog::Asked;
using sdb::catalog::Change;
using sdb::catalog::Constraint;
using sdb::catalog::Kind;
using sdb::catalog::NewObject;
using sdb::catalog::TableDefinition;

namespace {

constexpr std::string_view kCreateTable = "CREATE_TABLE";

std::vector<ParsedColumn> ColumnsOfQuery(const CreateTableInfo& info,
                                         BoundStatement& query) {
  if (info.columns.size() > query.names.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("too many column names were specified"));
  }
  auto listed = info.columns | std::views::transform(&ParsedColumn::name);
  CheckColumnNames(listed);
  absl::c_copy(listed, query.names.begin());
  MakeDistinct(query.names);
  std::vector<ParsedColumn> columns;
  columns.reserve(query.names.size());
  for (size_t i = 0; i != query.names.size(); ++i) {
    columns.push_back({.name = query.names[i], .type = query.types[i]});
  }
  return columns;
}

void FreeNamesOf(Change& change, const sdb::catalog::Object& table) {
  std::vector<sdb::catalog::Oid> parts;
  const auto oid = table.header.oid;
  change.View().ForEachReference(
    oid, [&](const sdb::catalog::ReferenceKey& key) {
      const auto& user = change.View().Get(key.object);
      const auto* sequence = user.If<sdb::catalog::SequenceDefinition>();
      if (user.header.parent == oid || (sequence && sequence->table == oid)) {
        parts.push_back(key.object);
      }
    });
  for (const auto part : parts) {
    change.Drop(part);
  }
}

NewObject MakeTable(Binder& binder, const CreateTableInfo& info,
                    std::span<const ParsedColumn> columns, NewPlace& place) {
  Change change{binder.context, binder.GetRunScope().get()};
  MakeTemporarySchema(change, place.in.schema);
  auto header =
    NewHeader(change, Kind::Table, change.NewOid(place.in.temporary),
              place.in.schema, std::string{info.name.name});
  TableDefinition empty;
  const auto* old =
    info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT
      ? ReplacedBy(change, {header, std::make_shared<const TableDefinition>()})
      : nullptr;
  const auto* before = old ? &old->As<TableDefinition>() : nullptr;
  if (before) {
    header.oid = old->header.oid;
    empty.row_type = before->row_type;
    empty.array_type = before->array_type;
    FreeNamesOf(change, *old);
  } else {
    empty.row_type = change.NewOid(place.in.temporary);
    empty.array_type = change.NewOid(place.in.temporary);
  }
  change.Begin({header, std::make_shared<const TableDefinition>(empty)});
  TableBuilder table{binder, change, std::move(header), empty};
  for (const auto& column : columns) {
    const auto* same =
      before ? sdb::catalog::ColumnNamed(*before, column.name) : nullptr;
    table.AddColumn(column, same ? same->oid : 0);
  }
  table.AddValues(columns);
  for (const bool references : {false, true}) {
    for (const auto& constraint : info.constraints) {
      if ((constraint.type == Constraint::Type::Foreign) == references) {
        table.AddConstraint(constraint);
      }
    }
  }
  table.SetSort(info.sort);
  table.NameConstraints();
  const auto& view = binder.View();
  const auto& schema = view.Find(place.in.schema);
  const auto& database = view.Find(schema ? schema->header.parent : 0);
  auto& definition = table.Definition();
  definition.options = sdb::catalog::NewTableOptions(
    binder.context,
    database ? database->As<sdb::catalog::DatabaseDefinition>().options
             : sdb::catalog::Options{},
    EvaluateOptions(binder, info.options, "table option"));
  definition.tablespace = TablespaceFor(
    binder, info.tablespace, database ? database->header.oid : 0,
    place.in.temporary ? "temporary objects cannot be placed in a tablespace"
                       : "");
  definition.on_commit = info.on_commit;
  if (!place.session_object) {
    place.session_object = table.session_object;
  }
  return {
    .object = table.Table(),
    .together = std::move(table.sequences),
    .before = old ? old->definition : nullptr,
    .on_conflict = info.on_conflict,
  };
}

BoundStatement FillTable(Binder& binder, LogicalFillTable::Table table,
                         std::unique_ptr<LogicalOperator> rows) {
  auto& properties = binder.GetStatementProperties();
  properties.return_type = StatementReturnType::CHANGED_ROWS;
  properties.result_eagerness = ResultEagerness::FORCED;
  properties.always_require_rebind = true;
  BoundStatement result;
  result.names.emplace_back("Count");
  result.types.emplace_back(LogicalType::BIGINT);
  result.plan = std::make_unique<LogicalFillTable>(
    std::move(table), binder.GetRunScope(), std::move(rows));
  return result;
}

BoundStatement CreateOnServer(Binder& binder, const CreateTableInfo& info,
                              std::span<const ParsedColumn> columns,
                              const NewPlace& place,
                              std::unique_ptr<LogicalOperator> rows) {
  const auto& server = *place.in.server;
  auto statement = std::make_unique<CreateStatement>(info.Copy());
  auto& table = downCast<CreateTableInfo>(*statement->info);
  table.columns.assign(columns.begin(), columns.end());
  table.query.reset();
  for (auto& column : table.columns) {
    if (column.type.id() != LogicalTypeId::ANY) {
      binder.BindLogicalType(column.type);
    }
  }
  std::vector<std::string> path{place.in.remote_schema,
                                std::string{info.name.name}};
  if (!rows) {
    return SendToServer(binder, kCreateTable, server, std::move(path),
                        std::move(statement));
  }
  Check(binder.View(), binder.CheckAs(), server, sdb::catalog::AclMode::Usage)
    .Require();
  binder.GetStatementProperties().Writes(server.header.oid);
  return FillTable(binder,
                   NewRemoteTable{
                     .server = server.header.oid,
                     .statement = std::move(statement),
                     .path = std::move(path),
                   },
                   std::move(rows));
}

}  // namespace

BoundStatement BindCreateTable(Binder& binder, CreateTableInfo& info) {
  auto place = WhereToCreate(binder, info);
  const auto& name = info.name.name;
  if (!place.in.server) {
    if (auto skipped =
          SkipExisting(binder, kCreateTable, info, place.in.schema)) {
      return *std::move(skipped);
    }
  } else if (info.query &&
             info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT &&
             binder.GetLookup().FindRelation(Asked{.name = info.name})) {
    return BindNotice(
      binder, kCreateTable,
      absl::StrCat("relation \"", name, "\" already exists, skipping"));
  }
  if (info.on_commit != OnCommit::PreserveRows && !place.in.temporary) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                    ERR_MSG("ON COMMIT can only be used on temporary tables"));
  }
  if (!info.partition.empty() && !place.in.server) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("PARTITIONED BY is not supported"));
  }
  std::vector<ParsedColumn> of_query;
  std::unique_ptr<LogicalOperator> rows;
  if (info.query) {
    auto query = binder.Bind(*info.query->Copy());
    of_query = ColumnsOfQuery(info, query);
    if (info.with_data) {
      rows = std::move(query.plan);
    }
  }
  const std::span<const ParsedColumn> columns =
    info.query ? of_query : info.columns;
  CheckColumnNames(columns | std::views::transform(&ParsedColumn::name));
  if (place.in.server) {
    return CreateOnServer(binder, info, columns, place, std::move(rows));
  }
  auto created = MakeIn(binder, place, "table", name, [&] {
    return MakeTable(binder, info, columns, place);
  });
  created.notice = std::move(place.notice);
  if (!rows) {
    return BindCreate(binder, kCreateTable, std::move(created));
  }
  Writes(binder, created.object.header.oid);
  return FillTable(binder, std::move(created), std::move(rows));
}

}  // namespace duckdb
