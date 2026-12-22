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

#include <string_view>

#include "server/catalog/system/table.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/sdb/tables/credits.hpp"

namespace sdb::pg {
namespace {

constexpr SystemSqlColumn kSdbContributorsColumns[] = {
  {"name", irs::pg::kText, 0, false, false, kCCollation, 0, SystemKey::None},
};

constexpr SystemSql kSdbContributorsSql{
  .oid = kSdbContributorsTable,
  .schema = "pg_catalog",
  .name = "sdb_contributors",
  .relkind = 'r',
  .replident = 'n',
  .columns = kSdbContributorsColumns,
};

SystemRows<std::string_view> LoadContributors(SystemScan&) {
  return credits::Contributors();
}

constexpr auto kContributor =
  Shape<kSdbContributorsSql, const std::string_view>(
    Col<"name">([](std::string_view name) { return name; }));

}  // namespace

SystemTable gSdbContributors =
  SystemTableOf<ArrayTable<kContributor, &LoadContributors>>();

}  // namespace sdb::pg
