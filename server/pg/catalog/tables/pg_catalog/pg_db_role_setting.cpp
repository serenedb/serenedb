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

#include <absl/strings/str_cat.h>

#include <iresearch/main/settings.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "pg/catalog/tables/tables.h"

using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::SettingDefinition;

namespace sdb::pg {
namespace {

constexpr Kind kWithSettings[] = {Kind::Setting, Kind::Database};

struct SettingRow {
  const SettingDefinition& setting;
  const std::vector<std::string>& values;
};

class PgDbRoleSetting final : public SystemTableScan<kPgDbRoleSettingSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Instance,
    .kinds = kWithSettings,
  }};

  static constexpr auto kSetting = Shape<kSql, const SettingRow>(
    Col<"setdatabase">([](const auto& row) { return row.setting.database; }),
    Col<"setrole">([](const auto& row) { return row.setting.role; }),
    Col<"setconfig">([](const auto& row) -> const auto& { return row.values; }));

  void Row(const Object&, const SettingDefinition& setting) {
    std::vector<std::string> values;
    values.reserve(setting.values.size());
    for (const auto& [name, value] : setting.values) {
      const auto access =
        duckdb::Settings::GetAccess(Context(), duckdb::Identifier{name});
      if (!access || duckdb::Settings::CanRead(Role(), *access)) {
        values.push_back(absl::StrCat(name, "=", value));
      }
    }
    if (!values.empty()) {
      Emit<kSetting>({setting, values});
    }
  }

  void Row(const Object& database, const catalog::DatabaseDefinition&) {
    Version().ForEachIn(
      database.header.oid, catalog::NameSet::Settings,
      [&](std::string_view, const catalog::ObjectPtr& setting) {
        Row(*setting, setting->As<SettingDefinition>());
      });
  }
};

}  // namespace

constinit const SystemTable gPgDbRoleSetting = SystemTableOf<PgDbRoleSetting>();

}  // namespace sdb::pg
