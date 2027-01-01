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

#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/start.hpp"
#include "server/catalog/system/acl.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/builtin_functions.hpp"
#include "server/catalog/system/comments.hpp"
#include "server/catalog/system/scan_function.hpp"

using sdb::catalog::Object;
using sdb::catalog::ObjectPtr;

namespace sdb::pg {
namespace {

struct InitPrivilege {
  duckdb::idx_t objoid;
  duckdb::idx_t classoid;
  std::span<const catalog::Grant> grants;
  int32_t objsubid = 0;
};

SystemRows<InitPrivilege> LoadOfBuiltins(duckdb::ClientContext&) {
  static const auto kPrivileges = [] {
    constexpr auto kSchema =
      static_cast<catalog::Oid>(irs::pg::kPgCatalogSchema);
    std::vector<InitPrivilege> privileges;
    const auto add = [&](const ObjectPtr& object) {
      const auto& header = object->header;
      privileges.emplace_back(header.oid,
                              header.kind == catalog::Kind::SystemTable
                                ? kPgClassTable
                                : ClassOf(header.kind),
                              *GrantsOf(*object));
      const auto* table = object->If<catalog::SystemTableDefinition>();
      if (!table) {
        return;
      }
      const auto& sql =
        irs::utils::downCast<SystemTableInfo>(*table->scan.function_info)
          .table.Sql();
      for (size_t i = 0; i < sql.columns.size(); ++i) {
        if ((sql.public_columns >> i) & 1) {
          privileges.emplace_back(header.oid, kPgClassTable,
                                  std::span{&kPublicSelect, 1},
                                  static_cast<int32_t>(i + 1));
        }
      }
    };
    const auto& version = catalog::Builtins::Get().Version();
    version.ForEachIn(
      kSchema, catalog::NameSet::Relations,
      [&](std::string_view, const ObjectPtr& object) { add(object); });
    add(version.Find(kSchema));
    for (const auto& function : BuiltinFunctions::Get().All()) {
      if (const auto grants = GrantsOf(function)) {
        privileges.emplace_back(function.oid, kPgProcTable, *grants);
      }
    }
    return privileges;
  }();
  return std::span{kPrivileges};
}

class PgInitPrivs final : public SystemTableScan<kPgInitPrivsSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    ArraySource<InitPrivilege>{&LoadOfBuiltins, {}, {}},
    CatalogSource{
      .scope = SystemScope::Schemas,
      .kinds = kSchemas,
    }};

  static constexpr auto kPrivilege = Shape<kSql, const InitPrivilege>(
    Col<"objoid">(&InitPrivilege::objoid),
    Col<"classoid">(&InitPrivilege::classoid),
    Col<"objsubid">(&InitPrivilege::objsubid), Col<"privtype">(kAlways<'i'>),
    Col<"initprivs">(&InitPrivilege::grants));

  void Row(const InitPrivilege& privilege) { Emit<kPrivilege>(privilege); }

  void Row(const Object& object, const catalog::SchemaDefinition&) {
    const auto& header = object.header;
    if (header.name != catalog::kPublicSchema) {
      return;
    }
    const auto made =
      catalog::MakePublicSchema(header.oid, View().Get(header.parent).header);
    Row(InitPrivilege{
      .objoid = header.oid,
      .classoid = kPgNamespaceTable,
      .grants = made->header.grants,
    });
  }
};

}  // namespace

constinit const SystemTable gPgInitPrivs = SystemTableOf<PgInitPrivs>();

}  // namespace sdb::pg
