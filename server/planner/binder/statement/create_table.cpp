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

#include <iterator>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/current_names.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/parser/statement/create.hpp"
#include "server/planner/bind_context.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/binder/statement/table_builder.hpp"
#include "server/planner/operator/fill_table.hpp"
#include "server/planner/relation/plan.hpp"

namespace duckdb {

using sdb::catalog::Asked;
using sdb::catalog::Change;
using sdb::catalog::Constraint;
using sdb::catalog::Kind;
using sdb::catalog::NewObject;
using sdb::catalog::TableDefinition;

namespace {

constexpr std::string_view kCreateTable = "CREATE_TABLE";

struct TableLike {
  explicit TableLike(Binder& binder, const CreateTableInfo& written)
    : info{written} {
    size_t added = 0;
    for (const auto& like : written.likes) {
      std::vector<ParsedColumn> columns;
      Take(binder, like, columns);
      const auto place = info.columns.begin() + like.position + added;
      added += columns.size();
      info.columns.insert(place, std::make_move_iterator(columns.begin()),
                          std::make_move_iterator(columns.end()));
    }
    info.likes.clear();
  }

  void WriteComments(sdb::catalog::Object& created) const {
    const auto& table = created.As<TableDefinition>();
    const auto named = [](const auto& parts, std::string_view name) {
      return absl::c_find_if(
               parts, [&](const auto& part) { return part.name == name; })
        ->oid;
    };
    for (const auto& comment : _comments) {
      const auto part = comment.of_column
                          ? named(table.columns, comment.name)
                          : named(table.constraints, comment.name);
      sdb::catalog::PartOf(created.header, part).comment = comment.text;
    }
  }

  CreateTableInfo info;
  std::vector<CopiedIndex> indexes;

 private:
  struct Comment {
    std::string name;
    std::string text;
    bool of_column = false;
  };

  void Take(Binder& binder, const LikeClause& like,
            std::vector<ParsedColumn>& columns) {
    const auto relation = binder.GetLookup().GetRelation({.name = like.table});
    const auto kind = sdb::connector::KindOf(relation);
    if (kind != Kind::Table && kind != Kind::View &&
        kind != Kind::SystemTable) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("relation \"", sdb::connector::NameOf(relation),
                              "\" is invalid in LIKE clause"),
                      ERR_DETAIL(sdb::catalog::NotSupportedFor(kind)));
    }
    const auto* local = std::get_if<sdb::catalog::LocalRelation>(&relation);
    if (local) {
      Check(binder.View(), binder.CheckAs(), *local->object,
            sdb::catalog::AclMode::Select)
        .Require();
    }
    if (local && !local->directory && kind == Kind::Table) {
      TakeTable(binder, like, *local->object, columns);
      return;
    }
    for (const auto& column :
         sdb::connector::ColumnsOf(binder.context, relation)) {
      columns.push_back(
        {.name = Identifier{column.name}, .type = *column.type});
      if (column.not_null && kind != Kind::View) {
        info.constraints.push_back({.type = Constraint::Type::NotNull,
                                    .columns = {Identifier{column.name}}});
      }
    }
  }

  void TakeTable(Binder& binder, const LikeClause& like,
                 const sdb::catalog::Object& source,
                 std::vector<ParsedColumn>& columns) {
    const auto& table = source.As<TableDefinition>();
    const sdb::catalog::Printer printer{binder.View(), 0};
    const auto comment = [&](sdb::catalog::Oid part, const std::string& name,
                             bool of_column) {
      const auto* found =
        like.comments ? sdb::catalog::FindPart(source.header, part) : nullptr;
      if (found && !found->comment.empty()) {
        _comments.emplace_back(name, found->comment, of_column);
      }
    };
    columns.reserve(table.columns.size());
    for (const auto& column : table.columns) {
      using enum sdb::catalog::Column::Content;
      auto& copy = columns.emplace_back(ParsedColumn{
        .name = Identifier{column.name},
        .type = column.type,
      });
      const bool generated =
        column.content == Stored || column.content == Virtual;
      if (column.identity != sdb::catalog::Column::Identity::None) {
        if (like.identity) {
          copy.identity = sdb::catalog::IdentityOf(printer, column);
          copy.identity->sequence = {};
        }
      } else if (column.value && (generated ? like.generated : like.defaults)) {
        copy.value = WithCurrentNames(printer, *column.value);
        copy.content = column.content;
      }
      if (like.compression) {
        copy.compression = column.compression;
        copy.compression_level = column.compression_level;
      }
      comment(column.oid, column.name, true);
    }
    const auto names = sdb::catalog::NamesOfColumns(table);
    for (const auto& constraint : table.constraints) {
      using enum Constraint::Type;
      const bool is_key =
        constraint.type == Primary || constraint.type == Unique;
      if (constraint.type == Foreign || (is_key && !like.indexes) ||
          (constraint.type == Check && !like.constraints)) {
        continue;
      }
      auto& copy = info.constraints.emplace_back(ParsedConstraint{
        .type = constraint.type,
        .check_mode = constraint.check_mode,
      });
      copy.columns.reserve(constraint.columns.size());
      for (const auto column : constraint.columns) {
        copy.columns.emplace_back(names.at(column));
      }
      if (constraint.check) {
        copy.check = WithCurrentNames(printer, *constraint.check);
      }
      if (!is_key) {
        copy.name = Identifier{constraint.name};
        comment(constraint.oid, constraint.name, false);
      }
    }
    if (like.indexes) {
      TakeIndexes(binder, like, source, printer);
    }
  }

  void TakeIndexes(Binder& binder, const LikeClause& like,
                   const sdb::catalog::Object& source,
                   const sdb::catalog::Printer& printer) {
    const auto first = indexes.size();
    const auto oid = source.header.oid;
    binder.View().VersionOf(oid).ForEachIndex(
      oid, [&](const sdb::catalog::Object& index) {
        auto& copy = indexes.emplace_back(CopiedIndex{
          .oid = index.header.oid,
          .info = printer.Index(index),
        });
        copy.info.name = {};
        if (like.comments) {
          copy.comment = index.header.comment;
        }
      });
    absl::c_sort(
      std::span{indexes}.subspan(first),
      [](const CopiedIndex& a, const CopiedIndex& b) { return a.oid < b.oid; });
  }

  std::vector<Comment> _comments;
};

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

BoundStatement CreateWithIndexes(Binder& binder, NewObject created,
                                 std::vector<CopiedIndex> indexes) {
  Writes(binder, created.object.header.oid);
  return BindRun(binder, kCreateTable,
                 [created = std::move(created), indexes = std::move(indexes),
                  scope = binder.GetRunScope()](ClientContext& context) {
                   Change change{context, scope.get()};
                   const auto* table = Create(change, created);
                   const auto oid = table ? table->header.oid : 0;
                   std::move(change).Apply();
                   if (oid != 0) {
                     CopyIndexes(context, scope.get(), oid, indexes);
                   }
                 });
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

BoundStatement BindCreateTable(Binder& binder, CreateTableInfo& written) {
  auto place = WhereToCreate(binder, written);
  const auto& name = written.name.name;
  if (!place.in.server) {
    if (auto skipped =
          SkipExisting(binder, kCreateTable, written, place.in.schema)) {
      return *std::move(skipped);
    }
  } else if (written.query &&
             written.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT &&
             binder.GetLookup().FindRelation(Asked{.name = written.name})) {
    return BindNotice(
      binder, kCreateTable,
      absl::StrCat("relation \"", name, "\" already exists, skipping"));
  }
  if (written.on_commit != OnCommit::PreserveRows && !place.in.temporary) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                    ERR_MSG("ON COMMIT can only be used on temporary tables"));
  }
  if (!written.partition.empty() && !place.in.server) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("PARTITIONED BY is not supported"));
  }
  std::optional<TableLike> like;
  if (!written.likes.empty()) {
    like.emplace(binder, written);
  }
  const auto& info = like ? like->info : written;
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
    if (like && !like->indexes.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("LIKE ... INCLUDING INDEXES cannot copy indexes to \"",
                place.in.server->header.name, "\""));
    }
    return CreateOnServer(binder, info, columns, place, std::move(rows));
  }
  auto created = MakeIn(binder, place, "table", name, [&] {
    return MakeTable(binder, info, columns, place);
  });
  created.notice = std::move(place.notice);
  if (like) {
    like->WriteComments(created.object);
    return CreateWithIndexes(binder, std::move(created),
                             std::move(like->indexes));
  }
  if (!rows) {
    return BindCreate(binder, kCreateTable, std::move(created));
  }
  Writes(binder, created.object.header.oid);
  return FillTable(binder, std::move(created), std::move(rows));
}

}  // namespace duckdb
