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
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/definition.h"
#include "catalog/place_script.h"
#include "catalog/print.h"
#include "catalog/session.h"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/function/scalar/like_matcher.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/connection.hpp"
#include "iresearch/shell/shell_state.hpp"

namespace duckdb_shell {
namespace {

namespace catalog = sdb::catalog;

struct DumpedTable {
  std::string read_from;
  std::string insert_into;
};

struct Dumped {
  std::string before_rows;
  std::vector<DumpedTable> tables;
  std::string after_rows;
};

class NamePatterns {
 public:
  explicit NamePatterns(std::span<const std::string> patterns) {
    _matchers.reserve(patterns.size());
    for (const auto& pattern : patterns) {
      auto matcher = duckdb::LikeMatcher::CreateLikeMatcher(pattern);
      if (!matcher) {
        throw duckdb::InvalidInputException("invalid pattern \"%s\"", pattern);
      }
      _matchers.push_back(std::move(matcher));
    }
  }

  bool Empty() const { return _matchers.empty(); }
  bool Match(std::string_view name) const {
    const duckdb::string_t text{name};
    return absl::c_any_of(_matchers, [&](const auto& matcher) {
      return matcher->HasPlan() ? matcher->MatchPlan(text)
                                : matcher->Match(text);
    });
  }

 private:
  std::vector<std::unique_ptr<duckdb::LikeMatcher>> _matchers;
};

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

Dumped DumpOf(duckdb::ClientContext& context, const NamePatterns& patterns) {
  const auto& view = context.View();
  const auto current = context.Session().Place();
  const auto place = current ? current : view.TemporarySchema();
  Dumped dumped;
  if (place == 0) {
    return dumped;
  }
  auto script =
    ScriptOf(view, place, [&](const catalog::Object& object) {
      return patterns.Empty() || (catalog::IsRelation(object.header.kind) &&
                                  patterns.Match(object.header.name));
    });
  dumped.before_rows = std::move(script.before_rows);
  if (current != 0) {
    dumped.before_rows.insert(0, "SET search_path TO '';\n");
  }
  dumped.after_rows = std::move(script.after_rows);
  dumped.tables.reserve(script.tables.size());
  for (const auto* table : script.tables) {
    dumped.tables.push_back(TableOf(view, place, *table));
  }
  return dumped;
}

Dumped DumpOfServer(duckdb::Connection& connection, std::string_view server,
                    const NamePatterns& patterns) {
  Dumped dumped;
  const auto each = [&](std::string_view kind, auto&& add) {
    auto rows = connection.Query(absl::StrCat(
      "SELECT schema_name, ", kind, "_name, rtrim(sql, ';') FROM sdb_", kind,
      "s() WHERE database_name = ", duckdb::SQLString::ToString(server),
      " ORDER BY ALL"));
    if (rows->HasError()) {
      rows->ThrowError();
    }
    for (auto& row : *rows) {
      if (const auto name = row.template GetValue<std::string>(1);
          !row.IsNull(2) && (patterns.Empty() || patterns.Match(name))) {
        absl::StrAppend(&dumped.before_rows,
                        row.template GetValue<std::string>(2), ";\n");
        add(row.template GetValue<std::string>(0), name);
      }
    }
  };
  each("table", [&](std::string_view schema, std::string_view name) {
    const auto table =
      absl::StrCat(duckdb::SQLIdentifier::ToString(schema), ".",
                   duckdb::SQLIdentifier::ToString(name));
    dumped.tables.push_back({
      .read_from = absl::StrCat("SELECT * FROM ", table),
      .insert_into = table,
    });
  });
  each("view", [](std::string_view, std::string_view) {});
  return dumped;
}

}  // namespace

void ShellState::Dump(std::span<const std::string> patterns) {
  const NamePatterns names{patterns};
  auto& context = *conn->context;
  std::string server;
  Dumped dumped;
  context.RunFunctionInTransaction([&] {
    const auto& place = context.View().Find(context.Session().Place());
    if (place && place->header.kind == catalog::Kind::Server) {
      server = place->header.name;
    } else {
      dumped = DumpOf(context, names);
    }
  });
  if (!server.empty()) {
    dumped = DumpOfServer(*conn, server, names);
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

}  // namespace duckdb_shell
