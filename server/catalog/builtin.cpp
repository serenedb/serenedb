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

#include "catalog/builtin.h"

#include <absl/base/no_destructor.h>

#include <iresearch/pg/catalog/oids.hpp>
#include <span>
#include <utility>

#include "catalog/names.h"
#include "catalog/role_option.h"
#include "pg/catalog/oids.h"

namespace sdb::catalog {
namespace {

inline constexpr Oid kFirstUnnumbered = 32'768;

struct PredefinedRole {
  duckdb::idx_t oid;
  std::string_view name;
  RoleOption options;
  std::span<const duckdb::idx_t> member_of;
};

#include "pg/catalog/generated/predefined_roles.gen.inc"

Oid ScopeOf(NameSet set) noexcept {
  switch (set) {
    case NameSet::Relations:
    case NameSet::Types:
    case NameSet::Functions:
    case NameSet::Dictionaries:
    case NameSet::Collations:
    case NameSet::CopyFormats:
    case NameSet::Pragmas:
    case NameSet::CoordinateSystems:
      return static_cast<Oid>(irs::pg::kPgCatalogSchema);
    default:
      return 0;
  }
}

}  // namespace

Builtins& Builtins::Get() {
  static absl::NoDestructor<Builtins> gBuiltins;
  return *gBuiltins;
}

Builtins::Builtins() : _next{kFirstUnnumbered} {
  for (const auto& schema : irs::pg::kSystemNamespaces) {
    AddSchema(std::string{schema.name}, static_cast<Oid>(schema.oid));
  }
  for (const auto& role : kPredefinedRoles) {
    auto definition = std::make_shared<RoleDefinition>();
    definition->options = role.options;
    const auto member = Add(0, Kind::Role, std::string{role.name},
                            std::move(definition), static_cast<Oid>(role.oid));
    for (const auto granted : role.member_of) {
      auto membership = std::make_shared<MembershipDefinition>();
      membership->role = static_cast<Oid>(granted);
      membership->member = member;
      membership->grantor = kBootstrapRole;
      Add(0, Kind::Membership, {}, std::move(membership));
    }
  }
  Add(0, Kind::Tablespace, "pg_default",
      std::make_shared<TablespaceDefinition>(),
      static_cast<Oid>(pg::kPgDefaultTablespace));
  Add(0, Kind::Tablespace, "pg_global",
      std::make_shared<TablespaceDefinition>(),
      static_cast<Oid>(pg::kPgGlobalTablespace));
}

Oid Builtins::AddSchema(std::string name, Oid oid) {
  return Add(0, Kind::Schema, std::move(name),
             std::make_shared<SchemaDefinition>(), oid);
}

Oid Builtins::Add(Oid schema, Kind kind, std::string name,
                  std::shared_ptr<const Definition> definition, Oid oid) {
  return Add(
    {
      .oid = oid,
      .parent = schema,
      .kind = kind,
      .name = std::move(name),
    },
    std::move(definition));
}

Oid Builtins::Add(Header header, std::shared_ptr<const Definition> definition) {
  SDB_ASSERT(!Closed());
  if (header.oid == 0) {
    header.oid = _next++;
  }
  const auto oid = header.oid;
  SDB_ASSERT(IsBuiltin(oid));
  _added.emplace_back(Put{std::make_shared<const Object>(
    Object{std::move(header), std::move(definition)})});
  return oid;
}

void Builtins::Close() {
  SDB_ASSERT(!Closed());
  _version = CatalogVersion{}.With(std::exchange(_added, {}));
}

const Object* Builtins::Find(NameSet set, std::string_view name) const noexcept {
  const auto& version = Version();
  const auto scope = ScopeOf(set);
  if (set != NameSet::Functions) {
    return version.Find(version.Find(NameView{scope, set, name})).get();
  }
  const Object* found = nullptr;
  version.ForEachFunction(scope, name, [&](const ObjectPtr& function) {
    if (!found) {
      found = function.get();
    }
  });
  return found;
}

const Object* Builtins::Find(Kind kind, std::string_view name) const noexcept {
  const auto set = SetOf(kind);
  if (set != NameSet::Functions) {
    const auto* object = Find(set, name);
    return object && object->header.kind == kind ? object : nullptr;
  }
  const Object* found = nullptr;
  Version().ForEachFunction(ScopeOf(set), name,
                            [&](const ObjectPtr& function) {
                              if (!found && function->header.kind == kind) {
                                found = function.get();
                              }
                            });
  return found;
}

}  // namespace sdb::catalog
