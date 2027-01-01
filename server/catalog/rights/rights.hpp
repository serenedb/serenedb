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

#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/catalog/view.hpp"

namespace sdb::catalog {

enum class StatementRule : uint8_t {
  Export,
  CopyDatabase,
  Detach,
  Attach,
  CreateSecret,
  DropSecret,
  CreateTablespace,
  CreateDatabase,
  AlterDatabaseOwner,
  CreateSubscription,
  CreateRole,
  CreateSuperuserRole,
  CreateCreateDbRole,
  CreateReplicationRole,
  CreateBypassRlsRole,
  DropRole,
  Checkpoint,
  SetSessionAuthorization,
};

class [[nodiscard]] PrivilegeCheck final {
 public:
  enum class Denial : uint8_t {
    None,
    Privilege,
    NotOwner,
    ParentPrivilege,
    NoSetRole,
    SuperuserRole,
    NoCreateRole,
    NoAdminOption,
    NoTemporaryObjects,
    Hidden,
    Statement,
    Capability,
  };

  PrivilegeCheck() = default;
  PrivilegeCheck(Denial denial, const Object* object) noexcept
    : _object{object}, _denial{denial} {}
  PrivilegeCheck(StatementRule rule) noexcept
    : _denial{Denial::Statement}, _rule{rule} {}

  explicit operator bool() const noexcept { return _denial == Denial::None; }
  Denial Why() const noexcept { return _denial; }

  void Require(std::string_view name = {}) const {
    if (_denial != Denial::None) {
      Throw(name);
    }
  }

 private:
  [[noreturn]] void Throw(std::string_view name) const;

  const Object* _object = nullptr;
  Denial _denial = Denial::None;
  StatementRule _rule = StatementRule::Export;
};

PrivilegeCheck Check(const CatalogView& view, const RoleAccess& role,
                     const Object& object, AclMode use);
PrivilegeCheck Check(const CatalogView& view, const RoleAccess& role,
                     const Object& relation, std::span<const Oid> columns,
                     AclMode use);
PrivilegeCheck Check(const RoleAccess& role, StatementRule rule);
PrivilegeCheck Check(const RoleAccess& role, duckdb::RoleCapability capability);

void RequireMayOwn(Oid owner, const Header& header);

bool Sees(const CatalogView& view, const RoleAccess& role,
          const Object& object);
bool SeesActivityOf(const CatalogView& view, const RoleAccess& observer,
                    Oid role, Oid database);

class RightsInVersion final {
 public:
  RightsInVersion(const CatalogView& view, const CatalogVersion& version,
                  const RoleAccess& role) noexcept
    : _view{view}, _version{version}, _role{role} {}

  PrivilegeCheck Check(const Object& object, AclMode use);
  PrivilegeCheck Check(const Object& relation, std::span<const Oid> columns,
                       AclMode use);
  bool Sees(const Object& object);

 private:
  const CatalogVersion& VersionOf(Oid oid) const noexcept;
  const Object* Find(Oid oid) const noexcept {
    return VersionOf(oid).Find(oid).get();
  }
  Oid PlaceOf(const Object& object) const noexcept {
    return VersionOf(object.header.oid).PlaceOf(object);
  }
  const RoleAccess& RoleIn(Oid place) const noexcept {
    return _version.Roles().In(_role, place);
  }

  AclMode Held(const RoleAccess& role, const Object& object,
               bool grant_option) const;
  bool Holds(const RoleAccess& role, const Object& object, AclMode use) const;
  PrivilegeCheck Owns(const RoleAccess& role, const Object& object) const;
  PrivilegeCheck CreatesIn(const RoleAccess& role, const Object& container,
                           PrivilegeCheck::Denial denial) const;
  PrivilegeCheck Rules(const RoleAccess& role, const Object& object,
                       AclMode use);
  bool SeesByGrants(const RoleAccess& role, const Object& object) const;

  const CatalogView& _view;
  const CatalogVersion& _version;
  const RoleAccess& _role;
  const RoleAccess* _in_schema = nullptr;
  Oid _schema = 0;
  bool _schema_shown = false;
  bool _schema_owned = false;
};

class Observer final {
 public:
  Observer(const CatalogView& view, const RoleAccess& role) noexcept;

  bool Sees(const Object& object) { return _sees_all || HasRight(object); }

 private:
  bool HasRight(const Object& object);

  const CatalogView& _view;
  RightsInVersion _stored;
  RightsInVersion _newest;
  bool _sees_all;
};

struct Grantor {
  Oid role = 0;
  AclMode options = AclMode::NoRights;
};

struct GrantChange {
  Oid grantee = kPublic;
  Oid grantor = 0;
  AclMode rights = AclMode::NoRights;
  bool revoke = false;
  bool grant_option = false;
  bool cascade = false;
};

std::optional<AclMode> FindPrivilege(std::string_view keyword, AclMode allowed);
std::optional<AclMode> ParsePrivilege(std::string_view keyword, Kind kind);

Grantor BestGrantor(std::span<const Oid> roles, Oid owner, AclMode needed,
                    std::span<const Grant> grants,
                    std::span<const Grant> column_grants);
std::vector<Grant> OwnGrants(Kind kind, Oid owner);
std::optional<std::vector<Grant>> DefaultGrants(const CatalogView& view,
                                                Kind kind, Oid owner,
                                                Oid parent);
void ApplyGrant(std::vector<Grant>& grants, const GrantChange& change,
                Oid owner, const RoleGraph& roles, Oid database);
void ReplaceOwner(std::vector<Grant>& grants, Oid before, Oid after);

}  // namespace sdb::catalog
