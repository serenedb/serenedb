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
#include <iresearch/common/enums/role_capability.hpp>
#include <span>
#include <string_view>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/privileges.h"
#include "catalog/role_graph.h"
#include "catalog/view.h"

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
  CreateServer,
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
  };

  PrivilegeCheck() = default;
  PrivilegeCheck(Denial denial, const Object* object) noexcept
    : _object{object}, _denial{denial} {}
  PrivilegeCheck(StatementRule rule) noexcept
    : _denial{Denial::Statement}, _rule{rule} {}

  explicit operator bool() const noexcept { return _denial == Denial::None; }
  Denial Why() const noexcept { return _denial; }

  void Require() const {
    if (_denial != Denial::None) {
      Throw();
    }
  }

 private:
  [[noreturn]] void Throw() const;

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

bool Sees(const CatalogView& view, const RoleAccess& role,
          const Object& object);

struct Grantor {
  Oid role = 0;
  AclMode options = AclMode::NoRights;
};

Grantor BestGrantor(std::span<const Oid> roles, Oid owner, AclMode needed,
                    std::span<const Grant> grants,
                    std::span<const Grant> column_grants);
std::vector<Grant> DefaultGrants(const CatalogView& view, Kind kind, Oid owner,
                                 Oid schema);

}  // namespace sdb::catalog
