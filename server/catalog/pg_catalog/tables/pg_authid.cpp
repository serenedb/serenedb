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

#include "server/catalog/entry/role_helpers.hpp"
#include "server/catalog/system/table.hpp"
#include "server/catalog/system/array_table.hpp"

namespace sdb::pg {
namespace {

constexpr SystemIndex kAuthidIndexes[] = {
  {kPgAuthidSql["oid"], SystemLookup::Object},
  {kPgAuthidSql["rolname"], SystemLookup::Object},
};

template<catalog::RoleOption Option>
constexpr auto kHas = [](const duckdb::RoleEntry& role) {
  return HasOption(role.Options(), Option);
};

class PgAuthid final : public SystemTableScan<kPgAuthidSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10;

  static constexpr std::tuple kSources{CatalogSetSource{
    SystemCatalog::Cluster, duckdb::CatalogType::ROLE_ENTRY, kAuthidIndexes}};

  static constexpr auto kRole = Shape<kSql, const duckdb::RoleEntry>(
    Col<"oid">(&duckdb::CatalogEntry::oid),
    Col<"rolname">(&duckdb::CatalogEntry::name),
    Col<"rolsuper">(&duckdb::RoleEntry::IsSuperuser),
    Col<"rolinherit">(kHas<catalog::RoleOption::Inherit>),
    Col<"rolcreaterole">(kHas<catalog::RoleOption::CreateRole>),
    Col<"rolcreatedb">(kHas<catalog::RoleOption::CreateDb>),
    Col<"rolcanlogin">(&duckdb::RoleEntry::CanLogin),
    Col<"rolreplication">(kHas<catalog::RoleOption::Replication>),
    Col<"rolbypassrls">(kHas<catalog::RoleOption::BypassRls>),
    Col<"rolconnlimit">(&duckdb::RoleEntry::ConnLimit),
    Col<"rolpassword">([](const auto& role) {
      return NonEmpty<std::string_view>(role.Password());
    }),
    Col<"rolvaliduntil">([](const auto& role) {
      return role.HasValidUntil()
               ? std::optional{duckdb::timestamp_tz_t{role.ValidUntil()}}
               : std::nullopt;
    }));

  void Row(const duckdb::RoleEntry& role) { Emit<kRole>(role); }
};

}  // namespace

SystemTable gPgAuthid = SystemTableOf<PgAuthid>();

}  // namespace sdb::pg
