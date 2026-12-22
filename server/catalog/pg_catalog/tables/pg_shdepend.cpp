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

#include <absl/functional/function_ref.h>

#include "server/catalog/entry/role.hpp"
#include <string>

#include "server/catalog/system/table.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/acl.hpp"

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgShdependSql["refobjid"], SystemLookup::Object},
};

struct SharedDependency {
  duckdb::idx_t dbid;
  duckdb::idx_t classid;
  duckdb::idx_t objid;
  int32_t objsubid;
  duckdb::idx_t refobjid;
  char deptype;
};

class PgShdepend final : public SystemTableScan<kPgShdependSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSetSource{
    SystemCatalog::Cluster, duckdb::CatalogType::ROLE_ENTRY, kIndexes}};

  static constexpr auto kDependency = Shape<kSql, const SharedDependency>(
    Col<"dbid">(&SharedDependency::dbid),
    Col<"classid">(&SharedDependency::classid),
    Col<"objid">(&SharedDependency::objid),
    Col<"objsubid">(&SharedDependency::objsubid),
    Col<"refclassid">([](const auto&) { return kPgAuthidTable; }),
    Col<"refobjid">(&SharedDependency::refobjid),
    Col<"deptype">(&SharedDependency::deptype));

  void Row(duckdb::RoleEntry& role) {
    if (role.oid == kRootUser) {
      return;
    }
    VisitRoleReferences(
      Context(), role.oid, Role(),
      [&](const RoleReference& reference, absl::FunctionRef<std::string()>) {
        if (reference.shown && reference.classid != irs::pg::kInvalidOid) {
          Emit<kDependency>({reference.dbid, reference.classid, reference.objid,
                             reference.objsubid, role.oid, reference.deptype});
        }
      });
  }
};

}  // namespace

SystemTable gPgShdepend = SystemTableOf<PgShdepend>();

}  // namespace sdb::pg
