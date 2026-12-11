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

#include <iresearch/catalog/catalog_entry/database_entry.hpp>
#include <iresearch/catalog/catalog_entry/role_entry.hpp>
#include <iresearch/main/settings.hpp>
#include <iterator>
#include <string_view>

#include "pg/catalog/engine/system_table.h"
#include "pg/catalog/tables/tables.h"

namespace sdb::pg {
namespace {

using Config = duckdb::vector<std::string>;

struct RoleSettingRow {
  const duckdb::RoleEntry& role;
  const Config& config;
};

struct DatabaseSettingRow {
  duckdb::idx_t database;
  duckdb::idx_t role;
  const Config& config;
};

class PgDbRoleSetting final : public SystemTableScan<kPgDbRoleSettingSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    CatalogSetSource{
      SystemCatalog::Cluster, duckdb::CatalogType::ROLE_ENTRY, {}},
    CatalogSetSource{
      SystemCatalog::Cluster, duckdb::CatalogType::DATABASE_ENTRY, {}}};

  static constexpr auto kRoleSetting = Shape<kSql, const RoleSettingRow>(
    Col<"setrole">([](const auto& row) { return row.role.oid; }),
    Col<"setconfig">(
      [](const auto& row) -> const auto& { return row.config; }));

  static constexpr auto kDatabaseSetting =
    Shape<kSql, const DatabaseSettingRow>(
      Col<"setdatabase">(&DatabaseSettingRow::database),
      Col<"setrole">(&DatabaseSettingRow::role),
      Col<"setconfig">(
        [](const auto& row) -> const auto& { return row.config; }));

  void Row(const duckdb::RoleEntry& role) {
    WithReadable(role.Config(), [&](const Config& config) {
      Emit<kRoleSetting>({role, config});
    });
  }

  void Row(const duckdb::DatabaseEntry& database) {
    for (const auto& setting : database.Settings()) {
      WithReadable(setting.config, [&](const Config& config) {
        Emit<kDatabaseSetting>({database.oid, setting.role, config});
      });
    }
  }

 private:
  bool Readable(std::string_view entry) const {
    const auto access = duckdb::Settings::GetAccess(
      Context(), duckdb::Identifier{entry.substr(0, entry.find('='))});
    return !access || duckdb::Settings::CanRead(Role(), *access);
  }

  void WithReadable(const Config& config,
                    absl::FunctionRef<void(const Config&)> emit) const {
    const auto readable = [&](std::string_view entry) {
      return Readable(entry);
    };
    if (absl::c_all_of(config, readable)) {
      if (!config.empty()) {
        emit(config);
      }
      return;
    }
    Config shown;
    absl::c_copy_if(config, std::back_inserter(shown), readable);
    if (!shown.empty()) {
      emit(shown);
    }
  }
};

}  // namespace

SystemTable gPgDbRoleSetting = SystemTableOf<PgDbRoleSetting>();

}  // namespace sdb::pg
