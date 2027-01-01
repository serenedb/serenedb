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
#include <string>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/open_cursor.hpp"

namespace sdb::pg {
namespace {

struct ListedCursor {
  std::string name;
  OpenCursor cursor;
};

SystemRows<ListedCursor> LoadCursors(duckdb::ClientContext& context) {
  std::vector<ListedCursor> rows;
  for (const auto& [name, cursor] : ConnectionContext::Get(context).cursors) {
    rows.push_back({.name = name, .cursor = cursor});
  }
  return rows;
}

class PgCursor final : public SystemTableScan<kPgCursorSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    ArraySource<ListedCursor>{&LoadCursors, {}, {}}};

  static constexpr auto kCursor = Shape<kSql, const ListedCursor>(
    Col<"name">([](const auto& row) -> const auto& { return row.name; }),
    Col<"statement">(
      [](const auto& row) -> const auto& { return row.cursor.statement; }),
    Col<"is_holdable">([](const auto& row) { return row.cursor.holdable; }),
    Col<"is_binary">([](const auto& row) { return row.cursor.binary; }),
    Col<"is_scrollable">([](const auto& row) { return row.cursor.scrollable; }),
    Col<"creation_time">([](const auto& row) { return row.cursor.created; }));

  void Row(const ListedCursor& cursor) { Emit<kCursor>(cursor); }
};

}  // namespace

constinit const SystemTable gPgCursor = SystemTableOf<PgCursor>();

}  // namespace sdb::pg
