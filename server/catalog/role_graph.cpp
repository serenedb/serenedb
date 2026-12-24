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

#include "catalog/role_graph.h"

#include <algorithm>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <tuple>
#include <utility>

#include "catalog/definition.h"

namespace sdb::catalog {
namespace {

constexpr auto kDatabaseOwner = static_cast<Oid>(
  duckdb::PredefinedRoleOid(duckdb::RoleCapability::DatabaseOwner));

}  // namespace

const RoleAccess& RoleAccess::System() {
  static constexpr RoleAccess kSystem{
    .options = ~RoleOption::None,
    .superuser = true,
  };
  return kSystem;
}

RoleGraph::RoleGraph(std::span<const ObjectPtr> roles,
                     std::span<const ObjectPtr> memberships,
                     std::span<const ObjectPtr> databases) {
  std::vector<Oid> all;
  all.reserve(roles.size());
  _options.reserve(roles.size());
  for (const auto& role : roles) {
    all.push_back(role->header.oid);
    _options.emplace(role->header.oid, role->As<RoleDefinition>().options);
  }
  _edges.reserve(memberships.size());
  for (const auto& object : memberships) {
    const auto& membership = object->As<MembershipDefinition>();
    if (_options.contains(membership.role)) {
      _edges.emplace_back(membership.member, membership.role,
                          membership.grantor, membership.admin_option,
                          membership.inherit_option, membership.set_option);
    }
  }
  absl::c_sort(_edges, [](const Edge& a, const Edge& b) {
    return std::tie(a.member, a.role, a.grantor) <
           std::tie(b.member, b.role, b.grantor);
  });
  _accesses = AccessesOf(all, 0);
  if (!_options.contains(kDatabaseOwner)) {
    return;
  }
  irs::containers::FlatHashMap<Oid, std::shared_ptr<const Accesses>> by_owner;
  for (const auto& database : databases) {
    const auto owner = database->header.owner;
    if (!_options.contains(owner)) {
      continue;
    }
    auto& accesses = by_owner[owner];
    if (!accesses) {
      std::vector<Oid> members{kDatabaseOwner};
      for (const auto& access : _accesses.roles) {
        if (access.BelongsTo(owner)) {
          members.push_back(access.role);
        }
      }
      accesses =
        std::make_shared<const Accesses>(AccessesOf(members, owner));
    }
    _by_database.emplace(database->header.oid, InDatabase{owner, accesses});
  }
}

const RoleAccess* RoleGraph::Accesses::Find(Oid role) const noexcept {
  const auto it = absl::c_lower_bound(
    roles, role,
    [](const RoleAccess& access, Oid value) { return access.role < value; });
  return it != roles.end() && it->role == role ? &*it : nullptr;
}

const RoleAccess* RoleGraph::Find(Oid role) const noexcept {
  return _accesses.Find(role);
}

const RoleAccess* RoleGraph::Find(Oid role, Oid database) const noexcept {
  if (const auto it = _by_database.find(database); it != _by_database.end()) {
    if (const auto* access = it->second.accesses->Find(role)) {
      return access;
    }
  }
  return Find(role);
}

std::vector<Oid> RoleGraph::Inherited(Oid role, Oid database) const {
  const auto it = _by_database.find(database);
  return Reached(role, &Edge::inherit,
                 it == _by_database.end() ? 0 : it->second.owner);
}

Oid RoleGraph::BestAdmin(Oid member, Oid role) const {
  if (member == role) {
    return 0;
  }
  for (const auto current : Inherited(member)) {
    if (absl::c_any_of(EdgesOf(current), [&](const Edge& edge) {
          return edge.role == role && edge.admin;
        })) {
      return current;
    }
  }
  return 0;
}

std::span<const RoleGraph::Edge> RoleGraph::EdgesOf(
  Oid member) const noexcept {
  const auto [first, last] = std::equal_range(
    _edges.begin(), _edges.end(), Edge{.member = member},
    [](const Edge& a, const Edge& b) { return a.member < b.member; });
  return {first, last};
}

std::vector<Oid> RoleGraph::Reached(Oid role, bool Edge::* option,
                                    Oid owner) const {
  std::vector<Oid> reached{role};
  irs::containers::FlatHashSet<Oid> seen{role};
  const auto reach = [&](Oid next) {
    if (seen.insert(next).second) {
      reached.push_back(next);
    }
  };
  for (size_t i = 0; i != reached.size(); ++i) {
    const auto member = reached[i];
    for (const auto& edge : EdgesOf(member)) {
      if (!option || edge.*option) {
        reach(edge.role);
      }
    }
    if (member == owner) {
      reach(kDatabaseOwner);
    }
  }
  return reached;
}

RoleGraph::Accesses RoleGraph::AccessesOf(std::span<const Oid> roles,
                                          Oid owner) const {
  struct Range {
    size_t begin = 0;
    size_t end = 0;
  };
  struct Ranges {
    Range closure;
    Range settable;
    Range administered;
    Range memberships;
  };
  Accesses accesses;
  std::vector<Ranges> ranges;
  ranges.reserve(roles.size());
  accesses.roles.reserve(roles.size());
  const auto append = [&](std::vector<Oid> members, Oid without) {
    absl::c_sort(members);
    const auto repeated = std::ranges::unique(members);
    members.erase(repeated.begin(), repeated.end());
    std::erase(members, without);
    const auto begin = accesses.members.size();
    accesses.members.insert(accesses.members.end(), members.begin(),
                            members.end());
    return Range{begin, accesses.members.size()};
  };
  std::vector<Oid> sorted{roles.begin(), roles.end()};
  absl::c_sort(sorted);
  for (const auto role : sorted) {
    const auto options = _options.at(role);
    accesses.roles.push_back({
      .role = role,
      .database_owner = role == kDatabaseOwner ? owner : 0,
      .options = options,
      .superuser = Has(options, RoleOption::Superuser),
    });
    auto memberships = Reached(role, nullptr, owner);
    std::vector<Oid> administered;
    for (const auto member : memberships) {
      for (const auto& edge : EdgesOf(member)) {
        if (edge.admin) {
          administered.push_back(edge.role);
        }
      }
    }
    ranges.push_back({
      .closure = append(Reached(role, &Edge::inherit, owner), role),
      .settable = append(Reached(role, &Edge::set, owner), role),
      .administered = append(std::move(administered), 0),
      .memberships = append(std::move(memberships), role),
    });
  }
  const auto members = [&](Range range) {
    return std::span<const Oid>{accesses.members}.subspan(
      range.begin, range.end - range.begin);
  };
  for (size_t i = 0; i != ranges.size(); ++i) {
    auto& access = accesses.roles[i];
    access.closure = members(ranges[i].closure);
    access.settable = members(ranges[i].settable);
    access.administered = members(ranges[i].administered);
    access.memberships = members(ranges[i].memberships);
    for (const auto capability : duckdb::PREDEFINED_ROLES) {
      if (access.Uses(static_cast<Oid>(duckdb::PredefinedRoleOid(capability)))) {
        access.predefined |= capability;
      }
    }
  }
  return accesses;
}

}  // namespace sdb::catalog
