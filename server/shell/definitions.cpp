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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/place_script.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/session.hpp"
#include "server/function/scalar/string/like_matcher.hpp"
#include "server/parser/options.hpp"
#include "server/planner/stored_definition.hpp"
#include "server/session/connection.hpp"
#include "server/session/connection_context.hpp"
#include "server/shell/state.hpp"

namespace duckdb_shell {
namespace {

namespace catalog = sdb::catalog;

struct Definition {
  std::string schema;
  std::string relation;
  std::string create;
  bool is_table = false;
};

struct DumpedTable {
  std::string read_from;
  std::string insert_into;
};

struct Dumped {
  std::string before_rows;
  std::vector<DumpedTable> tables;
  std::string after_rows;
};

class NamePattern final {
 public:
  explicit NamePattern(std::string_view pattern)
    : _pattern{pattern},
      _with_schema{absl::StrContains(pattern, '.')},
      _glob{pattern.find_first_of("*?[") != std::string_view::npos} {
    if (_glob) {
      return;
    }
    _like = duckdb::LikeMatcher::CreateLikeMatcher(_pattern);
    if (!_like) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE),
        ERR_MSG("LIKE pattern must not end with escape character"));
    }
  }

  bool Match(std::string_view schema, std::string_view relation) const {
    const auto name = _with_schema ? absl::StrCat(schema, ".", relation)
                                   : std::string{relation};
    if (_glob) {
      return ShellState::StringGlob(_pattern.c_str(), name.c_str());
    }
    const duckdb::string_t text{name};
    return _like->HasPlan() ? _like->MatchPlan(text) : _like->Match(text);
  }

 private:
  std::string _pattern;
  std::unique_ptr<duckdb::LikeMatcher> _like;
  bool _with_schema;
  bool _glob;
};

using Patterns = std::span<const NamePattern>;

bool Match(Patterns patterns, std::string_view schema,
           std::string_view relation) {
  return patterns.empty() ||
         absl::c_any_of(patterns, [&](const NamePattern& pattern) {
           return pattern.Match(schema, relation);
         });
}

const catalog::Object& RelationBehind(const catalog::CatalogView& view,
                                      const catalog::Object& object) {
  const auto kind = object.header.kind;
  return kind == catalog::Kind::Index || kind == catalog::Kind::Trigger
           ? view.Get(object.header.parent)
           : object;
}

const catalog::Object* CurrentServer(duckdb::ClientContext& context) {
  const auto& place = sdb::ConnectionContext::Get(context).View().Find(
    sdb::ConnectionContext::Get(context).Session().Place());
  return place && place->header.kind == catalog::Kind::Server ? place.get()
                                                              : nullptr;
}

void AddDefinitions(std::vector<Definition>& definitions,
                    const catalog::Printer& printer,
                    const catalog::Object& schema) {
  const auto& view = printer.View();
  view.ForEachIn(schema.header.oid, catalog::NameSet::Relations,
                 [&](std::string_view, const catalog::ObjectPtr& relation) {
                   definitions.push_back({
                     .schema = schema.header.name,
                     .relation = RelationBehind(view, *relation).header.name,
                     .create = absl::StrCat(printer.Create(*relation), ";"),
                     .is_table = relation->header.kind == catalog::Kind::Table,
                   });
                 });
}

std::vector<Definition> LocalDefinitions(duckdb::ClientContext& context) {
  const auto& view = sdb::ConnectionContext::Get(context).View();
  const auto place = sdb::ConnectionContext::Get(context).Session().Place();
  const auto temporary = view.TemporarySchema();
  const catalog::Printer printer{
    view, place ? place : temporary,
    sdb::ConnectionContext::Get(context).GetParserOptions().integer_division};
  std::vector<Definition> definitions;
  if (place != 0) {
    view.ForEachIn(place, catalog::NameSet::Schemas,
                   [&](std::string_view, const catalog::ObjectPtr& schema) {
                     AddDefinitions(definitions, printer, *schema);
                   });
  }
  if (temporary != 0) {
    AddDefinitions(definitions, printer, view.Get(temporary));
  }
  return definitions;
}

std::vector<Definition> RemoteDefinitions(duckdb::Connection& connection,
                                          std::string_view server) {
  std::vector<Definition> definitions;
  for (const std::string_view kind : {"table", "view"}) {
    auto rows = connection.Query(
      absl::StrCat("SELECT schema_name, ", kind, "_name, sql FROM sdb_", kind,
                   "s() WHERE sql IS NOT NULL AND database_name = ",
                   duckdb::SQLString::ToString(server),
                   " ORDER BY schema_name, ", kind, "_name"));
    if (rows->HasError()) {
      rows->ThrowError();
    }
    for (auto& row : *rows) {
      definitions.push_back({
        .schema = row.GetValue<std::string>(0),
        .relation = row.GetValue<std::string>(1),
        .create = row.GetValue<std::string>(2),
        .is_table = kind == "table",
      });
    }
  }
  return definitions;
}

DumpedTable TableOf(const catalog::CatalogView& view, catalog::Oid place,
                    const catalog::Object& table) {
  const auto& columns = table.As<catalog::TableDefinition>().columns;
  std::vector<std::string_view> written;
  written.reserve(columns.size());
  for (const auto& column : columns) {
    if (!column.IsGenerated()) {
      written.push_back(column.name);
    }
  }
  const auto list =
    absl::StrJoin(written, ",", duckdb::SQLIdentifierFormatter{});
  auto insert_into = catalog::Printer{view, place}.Name(table);
  if (written.size() != columns.size()) {
    absl::StrAppend(&insert_into, "(", list, ")");
  }
  return {
    .read_from = absl::StrCat("SELECT ", list, " FROM ",
                              catalog::Printer{view, 0}.Name(table)),
    .insert_into = std::move(insert_into),
  };
}

Dumped LocalDump(duckdb::ClientContext& context, Patterns patterns) {
  const auto& view = sdb::ConnectionContext::Get(context).View();
  const auto current = sdb::ConnectionContext::Get(context).Session().Place();
  const auto place = current ? current : view.TemporarySchema();
  if (place == 0) {
    return {};
  }
  const auto caller = catalog::SessionLookup(context);
  auto script = ScriptOf(
    {caller, place}, *caller.Scope().path, place,
    [&](const catalog::Object& object) {
      if (patterns.empty()) {
        return true;
      }
      const auto& relation = RelationBehind(view, object);
      return catalog::IsRelation(relation.header.kind) &&
             Match(patterns, view.Get(view.SchemaOf(relation)).header.name,
                   relation.header.name);
    },
    [&](const catalog::Object& function) {
      return duckdb::UsesOfText(context, function);
    });
  Dumped dumped{
    .before_rows = absl::StrCat(current ? script.set_path : "", script.settings,
                                script.before_rows),
    .after_rows = std::move(script.after_rows),
  };
  dumped.tables.reserve(script.tables.size());
  for (const auto* table : script.tables) {
    dumped.tables.push_back(TableOf(view, place, *table));
  }
  return dumped;
}

Dumped RemoteDump(duckdb::Connection& connection, std::string_view server,
                  Patterns patterns) {
  Dumped dumped;
  for (const auto& definition : RemoteDefinitions(connection, server)) {
    if (!Match(patterns, definition.schema, definition.relation)) {
      continue;
    }
    absl::StrAppend(&dumped.before_rows, definition.create, "\n");
    if (definition.is_table) {
      auto name =
        absl::StrCat(duckdb::SQLIdentifier::ToString(definition.schema), ".",
                     duckdb::SQLIdentifier::ToString(definition.relation));
      dumped.tables.push_back({
        .read_from = absl::StrCat("SELECT * FROM ", name),
        .insert_into = std::move(name),
      });
    }
  }
  return dumped;
}

}  // namespace

void ShellState::Dump(std::span<const std::string> names) {
  const std::vector<NamePattern> patterns{names.begin(), names.end()};
  auto& context = *conn->context;
  std::optional<std::string> server;
  Dumped dumped;
  context.RunFunctionInTransaction([&] {
    if (const auto* place = CurrentServer(context)) {
      server = place->header.name;
    } else {
      dumped = LocalDump(context, patterns);
    }
  });
  if (server) {
    dumped = RemoteDump(*conn, *server, patterns);
  }

  PrintSQL("BEGIN TRANSACTION;\n");
  PrintSQL(dumped.before_rows);
  const absl::Cleanup restore = [this, header = showHeader, before = mode,
                                 table = std::move(zDestTable)]() mutable {
    showHeader = header;
    mode = before;
    zDestTable = std::move(table);
  };
  showHeader = false;
  mode = RenderMode::INSERT;
  bool complete = true;
  for (auto& table : dumped.tables) {
    zDestTable = std::move(table.insert_into);
    complete &= ExecuteSQL(table.read_from) == SuccessState::SUCCESS;
  }
  PrintSQL(dumped.after_rows);
  PrintSQL(complete ? "COMMIT;\n" : "ROLLBACK; -- due to errors\n");
}

void ShellState::PrintDefinitions(std::optional<std::string_view> pattern,
                                  bool format) {
  std::vector<NamePattern> patterns;
  if (pattern) {
    patterns.emplace_back(*pattern);
  }
  auto& context = *conn->context;
  std::optional<std::string> server;
  std::vector<Definition> definitions;
  context.RunFunctionInTransaction([&] {
    if (const auto* place = CurrentServer(context)) {
      server = place->header.name;
    } else {
      definitions = LocalDefinitions(context);
    }
  });
  if (server) {
    definitions = RemoteDefinitions(*conn, *server);
  }
  for (auto& [schema, relation, create, _] : definitions) {
    if (!Match(patterns, schema, relation)) {
      continue;
    }
    if (!format) {
      absl::StrAppend(&create, "\n");
    } else if (FormatSQL(create) != MetadataResult::SUCCESS) {
      continue;
    }
    PrintSQL(create);
  }
}

}  // namespace duckdb_shell
