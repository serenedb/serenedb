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

#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "server/catalog/system/array_table.hpp"
#include "server/network/auth/ident_map.hpp"

namespace sdb::pg {
namespace {

struct IdentRow {
  uint32_t map_number = 0;
  std::string_view file_name;
  uint32_t line_number = 0;
  std::string_view map_name;
  std::string_view sys_name;
  std::string_view pg_username;
};

struct IdentRows {
  std::shared_ptr<const network::pg::hba::IdentMap> map =
    network::pg::hba::GetIdentMap();
  std::vector<IdentRow> rows;
};

SystemRows<IdentRow> LoadIdentMappings(duckdb::ClientContext&) {
  auto holder = std::make_shared<IdentRows>();
  const auto& map = *holder->map;
  holder->rows.reserve(map.lines.size());
  for (uint32_t number = 0; const auto& line : map.lines) {
    holder->rows.push_back({.map_number = ++number,
                            .file_name = map.files[line.file],
                            .line_number = line.line_number,
                            .map_name = line.map,
                            .sys_name = line.system_user.value,
                            .pg_username = line.role.value});
  }
  const std::span<const IdentRow> rows = holder->rows;
  return {rows, std::move(holder)};
}

constexpr auto kMapping = Shape<kPgIdentFileMappingsSql, const IdentRow>(
  Col<"map_number">(&IdentRow::map_number),
  Col<"file_name">(
    [](const auto& row) { return NonEmpty<std::string_view>(row.file_name); }),
  Col<"line_number">(&IdentRow::line_number),
  Col<"map_name">(&IdentRow::map_name), Col<"sys_name">(&IdentRow::sys_name),
  Col<"pg_username">(&IdentRow::pg_username),
  Col<"error">([](const auto&) { return std::optional<std::string_view>{}; }));

}  // namespace

constinit const SystemTable gPgIdentFileMappings =
  SystemTableOf<ArrayTable<kMapping, &LoadIdentMappings>>();

}  // namespace sdb::pg
