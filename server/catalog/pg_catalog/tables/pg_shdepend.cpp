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

#include "server/catalog/session.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/comments.hpp"
#include "server/session/connection_context.hpp"

using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgShdependSql["refobjid"], SystemLookup::Object},
};

struct SharedDependency {
  Oid dbid = 0;
  duckdb::idx_t classid = 0;
  Oid objid = 0;
  int32_t objsubid = 0;
  Oid refobjid = 0;
  char deptype = 'a';
};

class PgShdepend final : public SystemTableScan<kPgShdependSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Instance,
    .kinds = kRoles,
    .indexes = kIndexes,
    .builtin = true,
  }};

  static constexpr auto kDependency = Shape<kSql, const SharedDependency>(
    Col<"dbid">(&SharedDependency::dbid),
    Col<"classid">(&SharedDependency::classid),
    Col<"objid">(&SharedDependency::objid),
    Col<"objsubid">(&SharedDependency::objsubid),
    Col<"refclassid">(kAlways<kPgAuthidTable>),
    Col<"refobjid">(&SharedDependency::refobjid),
    Col<"deptype">(&SharedDependency::deptype));

  void Row(const Object& role, const catalog::RoleDefinition&) {
    const auto oid = role.header.oid;
    if (oid == catalog::kBootstrapRole) {
      return;
    }
    const auto dependents = [&](const catalog::CatalogVersion& version) {
      version.ForEachReference(oid, [&](const catalog::ReferenceKey& key) {
        const auto& object = *version.Find(key.object);
        if (key.part == 0) {
          Depend(object, oid);
        } else if (!Owns(object, oid)) {
          DependPart(object, key.part, oid);
        }
      });
    };
    const auto& view = View();
    dependents(view.Stored());
    if (&view.Session() != &view.Stored()) {
      dependents(view.Session());
    }
  }

 private:
  static bool Owns(const Object& object, Oid role) {
    const auto* privileges = object.If<catalog::DefaultPrivilegesDefinition>();
    return object.header.owner == role ||
           (privileges && privileges->role == role);
  }

  void Depend(const Object& object, Oid role) {
    const auto& header = object.header;
    SharedDependency row{
      .classid = ClassOf(header.kind),
      .objid = header.oid,
      .refobjid = role,
      .deptype = Owns(object, role) ? 'o' : 'a',
    };
    if (const auto* grants = object.If<catalog::WrapperGrantsDefinition>()) {
      row.objid = grants->wrapper;
    }
    const auto* membership = object.If<catalog::MembershipDefinition>();
    if (!membership || membership->grantor == role) {
      Put(object, row);
    }
  }

  void DependPart(const Object& object, Oid part, Oid role) {
    if (const auto attnum = AttnumOf(object, part)) {
      Put(object, {.classid = ClassOf(object.header.kind),
                   .objid = object.header.oid,
                   .objsubid = attnum,
                   .refobjid = role});
    }
  }

  void Put(const Object& object, SharedDependency row) {
    if (row.classid == 0 || !Sees(object)) {
      return;
    }
    if (!catalog::IsPlace(object.header.kind)) {
      const auto& view = View();
      row.dbid = view.PlaceOf(object);
      if (const auto& place = view.Find(row.dbid); place && !Sees(*place)) {
        return;
      }
      if (row.dbid == 0 && catalog::IsSession(object.header.oid)) {
        row.dbid = ConnectionContext::Get(Context()).Session().Place();
      }
    }
    Emit<kDependency>(row);
  }
};

}  // namespace

constinit const SystemTable gPgShdepend = SystemTableOf<PgShdepend>();

}  // namespace sdb::pg
