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

#include "server/catalog/rights/role_option.hpp"
#include "server/catalog/system/array_table.hpp"

using sdb::catalog::Object;
using sdb::catalog::RoleDefinition;
using sdb::catalog::RoleOption;

namespace sdb::pg {
namespace {

constexpr SystemIndex kAuthidIndexes[] = {
  {kPgAuthidSql["oid"], SystemLookup::Object},
  {kPgAuthidSql["rolname"], SystemLookup::Object},
};

template<RoleOption Option>
constexpr auto kHas = [](const Object& role) {
  return catalog::Has(role.As<RoleDefinition>().options, Option);
};

class PgAuthid final : public SystemTableScan<kPgAuthidSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Instance,
    .kinds = kRoles,
    .indexes = kAuthidIndexes,
    .builtin = true,
  }};

  static constexpr auto kRole = Shape<kSql, const Object>(
    Col<"oid">(kOid), Col<"rolname">(kName),
    Col<"rolsuper">(kHas<RoleOption::Superuser>),
    Col<"rolinherit">(kHas<RoleOption::Inherit>),
    Col<"rolcreaterole">(kHas<RoleOption::CreateRole>),
    Col<"rolcreatedb">(kHas<RoleOption::CreateDb>),
    Col<"rolcanlogin">(kHas<RoleOption::Login>),
    Col<"rolreplication">(kHas<RoleOption::Replication>),
    Col<"rolbypassrls">(kHas<RoleOption::BypassRls>),
    Col<"rolconnlimit">([](const auto& role) {
      return role.template As<RoleDefinition>().connection_limit;
    }),
    Col<"rolpassword">([](const auto& role) {
      return NonEmpty<std::string_view>(
        role.template As<RoleDefinition>().password);
    }),
    Col<"rolvaliduntil">([](const auto& role) {
      return role.template As<RoleDefinition>().valid_until;
    }));

  void Row(const Object& object, const RoleDefinition&) { Emit<kRole>(object); }
};

}  // namespace

constinit const SystemTable gPgAuthid = SystemTableOf<PgAuthid>();

}  // namespace sdb::pg
