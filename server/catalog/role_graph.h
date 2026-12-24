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

#include <iresearch/common/enums/role_capability.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <span>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/role_option.h"

namespace sdb::catalog {

struct RoleAccess {
  static const RoleAccess& System();

  bool IsSystem() const noexcept { return this == &System(); }
  bool Is(RoleOption option) const noexcept { return Has(options, option); }
  bool Uses(Oid other) const noexcept {
    return other == role || absl::c_binary_search(closure, other);
  }
  bool Uses(duckdb::RoleCapability roles) const noexcept {
    return (predefined & roles) != duckdb::RoleCapability::None;
  }
  bool MemberOf(Oid other) const noexcept { return superuser || Uses(other); }
  bool CanSet(Oid other) const noexcept {
    return superuser || other == role ||
           absl::c_binary_search(settable, other);
  }
  bool AdminOf(Oid other) const noexcept {
    return absl::c_binary_search(administered, other);
  }
  bool BelongsTo(Oid other) const noexcept {
    return other == role || absl::c_binary_search(memberships, other);
  }

  Oid role = 0;
  Oid database_owner = 0;
  RoleOption options = RoleOption::None;
  duckdb::RoleCapability predefined = duckdb::RoleCapability::None;
  bool superuser = false;
  std::span<const Oid> closure;
  std::span<const Oid> settable;
  std::span<const Oid> administered;
  std::span<const Oid> memberships;
};

class RoleGraph final {
 public:
  RoleGraph(std::span<const Object* const> roles,
            std::span<const Object* const> memberships,
            std::span<const Object* const> databases);

  RoleGraph(const RoleGraph&) = delete;
  RoleGraph& operator=(const RoleGraph&) = delete;

  const RoleAccess* Find(Oid role) const noexcept;
  const RoleAccess* Find(Oid role, Oid database) const noexcept;
  std::vector<Oid> Inherited(Oid role, Oid database = 0) const;
  Oid BestAdmin(Oid member, Oid role) const;

 private:
  struct Edge {
    Oid member = 0;
    Oid role = 0;
    Oid grantor = 0;
    bool admin = false;
    bool inherit = false;
    bool set = false;
  };
  struct Accesses {
    const RoleAccess* Find(Oid role) const noexcept;

    std::vector<Oid> members;
    std::vector<RoleAccess> roles;
  };
  struct InDatabase {
    Oid owner = 0;
    const Accesses* accesses = nullptr;
  };

  std::span<const Edge> EdgesOf(Oid member) const noexcept;
  std::vector<Oid> Reached(Oid role, bool Edge::* option, Oid owner) const;
  Accesses AccessesOf(std::span<const Oid> roles, Oid owner) const;

  irs::containers::FlatHashMap<Oid, RoleOption> _options;
  std::vector<Edge> _edges;
  Accesses _accesses;
  irs::containers::NodeHashMap<Oid, Accesses> _by_owner;
  irs::containers::FlatHashMap<Oid, InDatabase> _by_database;
};

}  // namespace sdb::catalog
