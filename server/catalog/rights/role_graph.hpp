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

#include <absl/algorithm/container.h>

#include <deque>
#include <span>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/rights/role_option.hpp"
#include "server/catalog/role_capability.hpp"

namespace sdb::catalog {

inline constexpr auto kDatabaseOwner = static_cast<Oid>(
  duckdb::PredefinedRoleOid(duckdb::RoleCapability::DatabaseOwner));

struct RoleAccess {
  static const RoleAccess& System();
  static const RoleAccess& Nobody();

  bool IsSystem() const noexcept { return this == &System(); }
  bool IsNobody() const noexcept { return this == &Nobody(); }
  bool Is(RoleOption option) const noexcept { return Has(options, option); }
  bool Uses(Oid other) const noexcept {
    return other == role || absl::c_binary_search(closure, other);
  }
  bool Uses(duckdb::RoleCapability roles) const noexcept {
    return (predefined & roles) != duckdb::RoleCapability::None;
  }
  bool MemberOf(Oid other) const noexcept { return superuser || Uses(other); }
  bool CanSet(Oid other) const noexcept {
    return superuser || other == role || absl::c_binary_search(settable, other);
  }
  bool AdminOf(Oid other) const noexcept {
    return absl::c_binary_search(administered, other);
  }
  bool BelongsTo(Oid other) const noexcept {
    return other == role || absl::c_binary_search(memberships, other);
  }

  Oid role = 0;
  Oid database = 0;
  RoleOption options = RoleOption::None;
  duckdb::RoleCapability predefined = duckdb::RoleCapability::None;
  bool superuser = false;
  std::span<const Oid> closure;
  std::span<const Oid> settable;
  std::span<const Oid> administered;
  std::span<const Oid> memberships;
};

struct RoleList {
  const RoleAccess* Find(Oid role) const noexcept;

  std::vector<Oid> members;
  std::vector<RoleAccess> roles;
};

struct RoleAccesses {
  struct InDatabase {
    Oid owner = 0;
    RoleAccess database_owner;
    const RoleList* members = nullptr;
  };

  RoleAccesses() = default;
  RoleAccesses(RoleAccesses&&) = default;
  RoleAccesses& operator=(RoleAccesses&&) = default;

  const RoleAccess* Find(Oid role) const noexcept {
    return everywhere.Find(role);
  }
  const RoleAccess* Find(Oid role, Oid database) const noexcept;
  const RoleAccess& In(const RoleAccess& role, Oid place) const noexcept;

  RoleList everywhere;
  std::deque<RoleList> members_of_owners;
  irs::containers::FlatHashMap<Oid, InDatabase> in_databases;
};

RoleAccesses CommonOf(const RoleAccesses& one, const RoleAccesses& other);

struct RoleEdge {
  auto operator<=>(const RoleEdge&) const = default;

  Oid member = 0;
  Oid role = 0;
  Oid grantor = 0;
  bool admin = false;
  bool inherit = false;
  bool set = false;
};

class RoleGraph final : public RoleAccesses {
 public:
  RoleGraph(std::span<const Object* const> roles,
            std::span<const Object* const> memberships,
            std::span<const Object* const> databases);

  std::span<const RoleEdge> EdgesOf(Oid member) const noexcept;
  std::vector<Oid> Inherited(Oid role, Oid database = 0) const;

 private:
  std::vector<RoleEdge> _edges;
};

}  // namespace sdb::catalog
