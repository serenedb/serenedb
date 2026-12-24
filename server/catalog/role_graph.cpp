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

#include <absl/container/btree_map.h>

#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iterator>
#include <limits>
#include <ranges>
#include <utility>

#include "catalog/definition.h"

namespace sdb::catalog {
namespace {

constexpr std::span<const Oid> RoleAccess::* kLists[] = {
  &RoleAccess::closure,
  &RoleAccess::settable,
  &RoleAccess::administered,
  &RoleAccess::memberships,
};

using RoleOptions = irs::containers::FlatHashMap<Oid, RoleOption>;

struct Member {
  auto operator<=>(const Member&) const = default;

  Oid role = 0;
  Oid member = 0;
};

struct Owners {
  auto operator<=>(const Owners&) const = default;

  Oid one = 0;
  Oid other = 0;
};

class ListBuilder {
 public:
  explicit ListBuilder(size_t roles) {
    _list.roles.reserve(roles);
    _ends.reserve(roles * std::size(kLists));
  }

  void Add(const RoleAccess& access) { _list.roles.push_back(access); }

  void List(std::span<const Oid> members, Oid without) {
    auto& all = _list.members;
    const auto begin = static_cast<ptrdiff_t>(all.size());
    absl::c_copy_if(members, std::back_inserter(all),
                    [&](Oid member) { return member != without; });
    const std::ranges::subrange added{all.begin() + begin, all.end()};
    absl::c_sort(added);
    all.erase(std::ranges::unique(added).begin(), all.end());
    _ends.push_back(all.size());
  }

  void Common(std::span<const Oid> a, std::span<const Oid> b) {
    absl::c_set_intersection(a, b, std::back_inserter(_list.members));
    _ends.push_back(_list.members.size());
  }

  RoleList Finish() && {
    const std::span<const Oid> members = _list.members;
    auto end = _ends.begin();
    size_t begin = 0;
    for (auto& access : _list.roles) {
      for (const auto list : kLists) {
        access.*list = members.subspan(begin, *end - begin);
        begin = *end++;
      }
    }
    return std::move(_list);
  }

 private:
  RoleList _list;
  std::vector<size_t> _ends;
};

class Walk {
 public:
  template<typename Next>
  std::span<const Oid> From(Oid role, Next&& next) {
    _reached.assign(1, role);
    _seen.clear();
    for (size_t i = 0; i != _reached.size(); ++i) {
      next(_reached[i], [&](Oid other) {
        if (other != role && _seen.insert(other).second) {
          _reached.push_back(other);
        }
      });
    }
    return _reached;
  }

 private:
  std::vector<Oid> _reached;
  irs::containers::FlatHashSet<Oid> _seen;
};

std::span<const RoleEdge> EdgesOf(std::span<const RoleEdge> edges,
                                  Oid member) noexcept {
  const auto [first, last] = absl::c_equal_range(
    edges, RoleEdge{.member = member},
    [](const RoleEdge& a, const RoleEdge& b) { return a.member < b.member; });
  return {first, last};
}

std::span<const Oid> Reached(Walk& walk, std::span<const RoleEdge> edges,
                             Oid owner, Oid role, bool RoleEdge::* option) {
  return walk.From(role, [&](Oid member, const auto& reach) {
    for (const auto& edge : EdgesOf(edges, member)) {
      if (!option || edge.*option) {
        reach(edge.role);
      }
    }
    if (member == owner) {
      reach(kDatabaseOwner);
    }
  });
}

RoleList ListOf(std::span<const Oid> roles, const RoleOptions& options,
                std::span<const RoleEdge> edges, Oid owner) {
  ListBuilder builder{roles.size()};
  Walk walk;
  std::vector<Oid> administered;
  for (const auto role : roles) {
    const auto own = options.at(role);
    builder.Add({
      .role = role,
      .options = own,
      .superuser = Has(own, RoleOption::Superuser),
    });
    builder.List(Reached(walk, edges, owner, role, &RoleEdge::inherit), role);
    builder.List(Reached(walk, edges, owner, role, &RoleEdge::set), role);
    const auto memberships = Reached(walk, edges, owner, role, nullptr);
    administered.clear();
    for (const auto member : memberships) {
      for (const auto& edge : EdgesOf(edges, member)) {
        if (edge.admin) {
          administered.push_back(edge.role);
        }
      }
    }
    builder.List(administered, 0);
    builder.List(memberships, role);
  }
  auto list = std::move(builder).Finish();
  for (auto& access : list.roles) {
    for (const auto capability : duckdb::PREDEFINED_ROLES) {
      if (access.Uses(
            static_cast<Oid>(duckdb::PredefinedRoleOid(capability)))) {
        access.predefined |= capability;
      }
    }
  }
  return list;
}

template<typename Find>
RoleList CommonOf(const RoleList& list, Find&& find) {
  ListBuilder builder{list.roles.size()};
  for (const auto& access : list.roles) {
    const RoleAccess* found = find(access.role);
    const auto& other = found ? *found : RoleAccess::Nobody();
    builder.Add({
      .role = access.role,
      .options = access.options & other.options,
      .predefined = access.predefined & other.predefined,
      .superuser = access.superuser && other.superuser,
    });
    for (const auto members : kLists) {
      builder.Common(access.*members, other.*members);
    }
  }
  return std::move(builder).Finish();
}

RoleAccess OwnerOf(Oid database, const RoleAccesses& roles) {
  auto access = *roles.Find(kDatabaseOwner);
  access.database = database;
  return access;
}

const RoleAccess* FindIn(const RoleAccesses::InDatabase& in,
                         const RoleAccesses& roles, Oid role) noexcept {
  if (role == kDatabaseOwner) {
    return &in.database_owner;
  }
  const auto* access = in.members->Find(role);
  return access ? access : roles.Find(role);
}

}  // namespace

const RoleAccess& RoleAccess::System() {
  static constexpr RoleAccess kSystem{
    .options = ~RoleOption::None,
    .superuser = true,
  };
  return kSystem;
}

const RoleAccess& RoleAccess::Nobody() {
  static constexpr RoleAccess kNobody{.role = std::numeric_limits<Oid>::max()};
  return kNobody;
}

const RoleAccess* RoleList::Find(Oid role) const noexcept {
  const auto it = absl::c_lower_bound(
    roles, role,
    [](const RoleAccess& access, Oid value) { return access.role < value; });
  return it != roles.end() && it->role == role ? &*it : nullptr;
}

const RoleAccess* RoleAccesses::Find(Oid role, Oid database) const noexcept {
  const auto it = in_databases.find(database);
  return it == in_databases.end() ? Find(role)
                                  : FindIn(it->second, *this, role);
}

const RoleAccess& RoleAccesses::In(const RoleAccess& role,
                                   Oid place) const noexcept {
  if (role.IsSystem()) {
    return role;
  }
  const auto it = in_databases.find(place);
  if (it == in_databases.end()) {
    return role;
  }
  const auto* access = FindIn(it->second, *this, role.role);
  return access && access->database == role.database ? *access
                                                     : RoleAccess::Nobody();
}

RoleAccesses CommonOf(const RoleAccesses& one, const RoleAccesses& other) {
  RoleAccesses common;
  common.everywhere =
    CommonOf(one.everywhere, [&](Oid role) { return other.Find(role); });
  absl::btree_map<Owners, const RoleList*> by_owners;
  for (const auto& [database, in] : one.in_databases) {
    const auto it = other.in_databases.find(database);
    const auto owner = it == other.in_databases.end() ? 0 : it->second.owner;
    auto& members = by_owners[Owners{.one = in.owner, .other = owner}];
    if (!members) {
      members = &common.members_of_owners.emplace_back(CommonOf(
        *in.members, [&](Oid role) { return other.Find(role, database); }));
    }
    common.in_databases.emplace(database,
                                RoleAccesses::InDatabase{
                                  .owner = in.owner,
                                  .database_owner = OwnerOf(database, common),
                                  .members = members,
                                });
  }
  return common;
}

RoleGraph::RoleGraph(std::span<const Object* const> roles,
                     std::span<const Object* const> memberships,
                     std::span<const Object* const> databases) {
  RoleOptions options;
  options.reserve(roles.size());
  std::vector<Oid> listed;
  listed.reserve(roles.size());
  for (const auto* role : roles) {
    listed.push_back(role->header.oid);
    options.emplace(role->header.oid, role->As<RoleDefinition>().options);
  }
  absl::c_sort(listed);
  _edges.reserve(memberships.size());
  for (const auto* object : memberships) {
    const auto& membership = object->As<MembershipDefinition>();
    if (options.contains(membership.role) &&
        options.contains(membership.member)) {
      _edges.emplace_back(membership.member, membership.role,
                          membership.grantor, membership.admin_option,
                          membership.inherit_option, membership.set_option);
    }
  }
  absl::c_sort(_edges);
  everywhere = ListOf(listed, options, _edges, 0);
  if (!options.contains(kDatabaseOwner)) {
    return;
  }

  std::vector<Member> members;
  members.reserve(_edges.size());
  for (const auto& edge : _edges) {
    members.emplace_back(edge.role, edge.member);
  }
  absl::c_sort(members);
  irs::containers::FlatHashMap<Oid, const RoleList*> by_owner;
  Walk walk;
  for (const auto* database : databases) {
    const auto owner = database->header.owner;
    auto& of_owner = by_owner[owner];
    if (!of_owner) {
      listed.clear();
      if (options.contains(owner)) {
        listed.assign_range(walk.From(owner, [&](Oid role, const auto& reach) {
          for (auto member = absl::c_lower_bound(members, Member{.role = role});
               member != members.end() && member->role == role; ++member) {
            reach(member->member);
          }
        }));
        absl::c_sort(listed);
      }
      of_owner =
        &members_of_owners.emplace_back(ListOf(listed, options, _edges, owner));
    }
    in_databases.emplace(database->header.oid, InDatabase{
                                                 .owner = owner,
                                                 .database_owner = OwnerOf(
                                                   database->header.oid, *this),
                                                 .members = of_owner,
                                               });
  }
}

std::vector<Oid> RoleGraph::Inherited(Oid role, Oid database) const {
  const auto it = in_databases.find(database);
  const auto owner = it == in_databases.end() ? 0 : it->second.owner;
  Walk walk;
  return {std::from_range,
          Reached(walk, _edges, owner, role, &RoleEdge::inherit)};
}

Oid RoleGraph::BestAdmin(Oid member, Oid role) const {
  if (member == role) {
    return 0;
  }
  Walk walk;
  for (const auto current :
       Reached(walk, _edges, 0, member, &RoleEdge::inherit)) {
    if (absl::c_any_of(EdgesOf(_edges, current), [&](const RoleEdge& edge) {
          return edge.role == role && edge.admin;
        })) {
      return current;
    }
  }
  return 0;
}

}  // namespace sdb::catalog
