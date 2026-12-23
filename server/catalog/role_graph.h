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
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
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
  RoleGraph(std::span<const ObjectPtr> roles,
            std::span<const ObjectPtr> memberships,
            std::span<const ObjectPtr> databases);

  RoleGraph(const RoleGraph&) = delete;
  RoleGraph& operator=(const RoleGraph&) = delete;

  const RoleAccess* Find(Oid role) const noexcept;
  const RoleAccess* Find(Oid role, Oid database) const noexcept;
  std::vector<Oid> Inherited(Oid role) const;
  Oid BestAdmin(Oid member, Oid role) const;

 private:
  std::vector<Oid> _arena;
  irs::containers::NodeHashMap<Oid, RoleAccess> _roles;
  irs::containers::NodeHashMap<Oid, std::shared_ptr<const RoleGraph>>
    _by_database;
};

}  // namespace sdb::catalog
