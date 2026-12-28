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

#include "server/catalog/version.hpp"

#include <absl/algorithm/container.h>

#include <atomic>
#include <functional>
#include <iterator>
#include <ranges>
#include <utility>
#include <variant>

#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/names.hpp"

namespace sdb::catalog {
namespace {

struct PartOwner {
  Oid part = 0;
  Oid object = 0;

  auto operator<=>(const PartOwner&) const = default;
};

uint64_t NextNumber() noexcept {
  static constinit std::atomic<uint64_t> gNumber = 0;
  return gNumber.fetch_add(1, std::memory_order_relaxed) + 1;
}

bool SameHalves(const Object& a, const Object& b) {
  return a.definition == b.definition && a.header == b.header;
}

bool SameDefinition(const ObjectPtr& before, const ObjectPtr& after) {
  return before && after && before->definition == after->definition;
}

bool RefersToTheSame(const Header& a, const Header& b) {
  return a.parent == b.parent && a.owner == b.owner && a.grants == b.grants &&
         a.parts == b.parts;
}

void DropMissingParts(Object& object) {
  auto& parts = object.header.parts;
  if (parts.empty()) {
    return;
  }
  auto kept = PartsOf(object);
  ForEachColumn(object,
                [&](const auto& column) { kept.push_back(column.oid); });
  absl::c_sort(kept);
  std::erase_if(parts, [&](const Part& part) {
    return !absl::c_binary_search(kept, part.oid);
  });
}

ObjectPtr Merged(const Object& started, const ObjectPtr& newest,
                 ObjectPtr mine) {
  const bool header = mine->header != started.header;
  const bool definition = mine->definition != started.definition;
  if ((header && newest->header != started.header) ||
      (definition && newest->definition != started.definition)) {
    ThrowConcurrentUpdate(started.header.name);
  }
  if (header && definition) {
    return mine;
  }
  if (!header && !definition) {
    return newest;
  }
  auto merged = std::make_shared<Object>(*newest);
  if (header) {
    merged->header = mine->header;
  } else {
    merged->definition = mine->definition;
    merged->running = mine->running;
  }
  DropMissingParts(*merged);
  return merged;
}

bool ChangesRoles(const Object* before, const Object* after) {
  if (!before || !after) {
    const auto kind = (before ? before : after)->header.kind;
    return kind == Kind::Role || kind == Kind::Membership ||
           kind == Kind::Database;
  }
  switch (before->header.kind) {
    case Kind::Role:
      return before->As<RoleDefinition>().options !=
             after->As<RoleDefinition>().options;
    case Kind::Membership:
      return before->definition != after->definition;
    case Kind::Database:
      return before->header.owner != after->header.owner;
    default:
      return false;
  }
}

std::shared_ptr<const RoleGraph> RolesOf(const CatalogVersion& version) {
  std::vector<const Object*> roles;
  std::vector<const Object*> memberships;
  std::vector<const Object*> databases;
  const auto add = [&](const CatalogVersion& from) {
    from.ForEachIn(0, NameSet::Roles,
                   [&](std::string_view, const ObjectPtr& role) {
                     roles.push_back(role.get());
                   });
    from.ForEachIn(0, NameSet::Memberships,
                   [&](std::string_view, const ObjectPtr& membership) {
                     memberships.push_back(membership.get());
                   });
  };
  if (const auto& builtins = Builtins::Get(); builtins.Closed()) {
    add(builtins.Version());
  }
  add(version);
  version.ForEachIn(0, NameSet::Places,
                    [&](std::string_view, const ObjectPtr& place) {
                      if (place->header.kind == Kind::Database) {
                        databases.push_back(place.get());
                      }
                    });
  return std::make_shared<const RoleGraph>(roles, memberships, databases);
}

struct NameAndOidLess {
  bool operator()(const ObjectName& a, const ObjectName& b) const noexcept {
    const NameView left = a.key;
    const NameView right = b.key;
    const auto order = left <=> right;
    return order != 0 ? order < 0 : a.oid < b.oid;
  }
};

template<typename Less = std::less<>, typename T, typename Erase, typename Put>
void Exchange(std::vector<T> before, std::vector<T> after, Erase erase,
              Put put) {
  irs::containers::SortUnique(before, Less{});
  irs::containers::SortUnique(after, Less{});
  std::vector<T> changed;
  absl::c_set_difference(before, after, std::back_inserter(changed), Less{});
  for (const auto& entry : changed) {
    erase(entry);
  }
  changed.clear();
  absl::c_set_difference(after, before, std::back_inserter(changed), Less{});
  for (auto& entry : changed) {
    put(std::move(entry));
  }
}

void AppendNames(std::vector<ObjectName>& to, const Object& object,
                 Oid schema) {
  to.append_range(std::views::as_rvalue(NamesOf(object, schema)));
}

void AppendParts(std::vector<PartOwner>& to, const Object& object) {
  for (const auto part : PartsOf(object)) {
    to.emplace_back(part, object.header.oid);
  }
}

void AppendColumns(std::vector<PartOwner>& to, const Object& object) {
  ForEachColumn(object, [&](const auto& column) {
    if (column.oid != 0) {
      to.emplace_back(column.oid, object.header.oid);
    }
  });
}

void ExchangeOwners(SharedArray<Oid>& owners, std::vector<PartOwner> before,
                    std::vector<PartOwner> after) {
  Exchange(
    std::move(before), std::move(after),
    [&](const PartOwner& part) { owners.Erase(part.part); },
    [&](const PartOwner& part) { owners.Put(part.part, part.object); });
}

void AppendReferences(std::vector<ReferenceKey>& to, const Object& object,
                      const CatalogVersion& version) {
  const auto& header = object.header;
  for (const auto& use : UsesOf(object)) {
    to.emplace_back(use.referenced, header.kind, header.oid, use.part);
    if (const auto owner = version.ObjectOfPart(use.referenced);
        owner != 0 && owner != header.oid) {
      to.emplace_back(owner, header.kind, header.oid, use.part);
    }
  }
}

}  // namespace

void ThrowConcurrentUpdate(std::string_view changed) {
  constexpr std::string_view kText =
    "could not serialize access due to concurrent update";
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
                  ERR_MSG(kText, changed.empty() ? "" : " of \"", changed,
                          changed.empty() ? "" : "\""));
}

CatalogVersion::CatalogVersion()
  : _number{NextNumber()}, _roles{[] {
      static const auto kNone = std::make_shared<const RoleGraph>(
        std::span<const Object* const>{}, std::span<const Object* const>{},
        std::span<const Object* const>{});
      return kNone;
    }()} {}

Oid CatalogVersion::Find(const NameView& name) const noexcept {
  if (_hashed) {
    const auto it = _hashed->find(name);
    return it != _hashed->end() ? it->second : 0;
  }
  const auto* named = _names.Find(name);
  return named ? named->oid : 0;
}

std::shared_ptr<const CatalogVersion> CatalogVersion::WithHashedNames() const {
  auto names = std::make_shared<irs::containers::FlatHashMap<NameView, Oid>>();
  _names.ForEachWhile(
    NameView{}, [](const NameKey&) { return true; },
    [&](const NameKey& key, Named named) { names->emplace(key, named.oid); });
  auto next = std::make_shared<CatalogVersion>(*this);
  next->_hashed = std::move(names);
  return next;
}

Oid CatalogVersion::OwnerOf(const Object& object) const noexcept {
  const auto& header = object.header;
  const auto owned_by = [&] -> Oid {
    switch (header.kind) {
      case Kind::Index:
      case Kind::Trigger:
        return header.parent;
      case Kind::Sequence:
        return object.As<SequenceDefinition>().table;
      case Kind::Job: {
        const auto* index = std::get_if<Oid>(&object.As<JobDefinition>().work);
        return index ? *index : 0;
      }
      default:
        return 0;
    }
  }();
  if (owned_by == 0) {
    return header.owner;
  }
  const auto& owner = Find(owned_by);
  return owner ? OwnerOf(*owner) : 0;
}

Oid CatalogVersion::PlaceOf(const Object& object) const noexcept {
  switch (object.header.kind) {
    case Kind::Database:
    case Kind::Server:
      return object.header.oid;
    case Kind::Schema:
    case Kind::Subscription:
    case Kind::DefaultPrivileges:
      return object.header.parent;
    default: {
      const auto& schema = Find(SchemaOf(object));
      return schema ? schema->header.parent : 0;
    }
  }
}

Oid CatalogVersion::SchemaOf(const Object& object) const noexcept {
  switch (object.header.kind) {
    case Kind::Index:
    case Kind::Trigger: {
      const auto& relation = Find(object.header.parent);
      return relation ? relation->header.parent : 0;
    }
    case Kind::Schema:
    case Kind::Subscription:
    case Kind::DefaultPrivileges:
      return 0;
    default:
      return object.header.parent;
  }
}

std::shared_ptr<CatalogVersion> CatalogVersion::With(
  std::span<const Operation> operations) const {
  return Changed(LastOf(operations));
}

void CatalogVersion::SetRunning(const ObjectPtr& object) {
  SDB_ASSERT(Find(object->header.oid)->definition == object->definition);
  _objects.Put(object->header.oid, object);
}

std::shared_ptr<const CatalogVersion> CatalogVersion::With(
  std::span<const Operation> operations, const CatalogVersion& base) const {
  auto changes = LastOf(operations);
  for (auto& change : changes) {
    const auto& started = base.Find(change.oid);
    const auto& newest = Find(change.oid);
    if (started == newest) {
      continue;
    }
    SDB_ASSERT(started);
    if (!newest) {
      ThrowConcurrentUpdate(started->header.name);
    }
    if (change.after) {
      change.after = Merged(*started, newest, std::move(change.after));
    } else if (!SameHalves(*started, *newest)) {
      ThrowConcurrentUpdate(started->header.name);
    }
  }
  return Changed(std::move(changes));
}

std::vector<CatalogVersion::Change> CatalogVersion::LastOf(
  std::span<const Operation> operations) {
  std::vector<Change> changes;
  changes.reserve(operations.size());
  for (const auto& operation : operations | std::views::reverse) {
    if (const auto* put = std::get_if<Put>(&operation)) {
      changes.emplace_back(put->object->header.oid, put->object);
    } else if (const auto* drop = std::get_if<Drop>(&operation)) {
      changes.emplace_back(drop->oid);
    }
  }
  absl::c_stable_sort(
    changes, [](const Change& a, const Change& b) { return a.oid < b.oid; });
  const auto earlier = std::ranges::unique(changes, {}, &Change::oid);
  changes.erase(earlier.begin(), earlier.end());
  return changes;
}

std::shared_ptr<CatalogVersion> CatalogVersion::Changed(
  std::vector<Change> changes) const {
  std::erase_if(changes, [&](const Change& change) {
    return change.after == Find(change.oid);
  });
  SDB_ASSERT(!_hashed);
  auto next = std::make_shared<CatalogVersion>(*this);
  next->_number = NextNumber();
  bool roles = false;
  for (const auto& change : changes) {
    roles |= ChangesRoles(Find(change.oid).get(), change.after.get());
    if (change.after) {
      SDB_ASSERT(absl::c_is_sorted(change.after->header.parts, PartLess{}));
      next->_objects.Put(change.oid, change.after);
    } else {
      next->_objects.Erase(change.oid);
    }
  }

  std::vector<ObjectName> old_names;
  std::vector<ObjectName> new_names;
  std::vector<PartOwner> old_parts;
  std::vector<PartOwner> new_parts;
  std::vector<PartOwner> old_columns;
  std::vector<PartOwner> new_columns;
  const auto is_changed = [&](Oid oid) {
    return absl::c_binary_search(
      changes, Change{.oid = oid},
      [](const Change& a, const Change& b) { return a.oid < b.oid; });
  };
  for (const auto& change : changes) {
    const auto& before = Find(change.oid);
    const auto& after = change.after;
    const auto from = before ? SchemaOf(*before) : 0;
    const auto to = after ? next->SchemaOf(*after) : 0;
    const bool same = SameDefinition(before, after);
    const bool moved =
      before && after && before->header.parent != after->header.parent;
    if (!same || moved || from != to ||
        before->header.name != after->header.name) {
      if (before) {
        AppendNames(old_names, *before, from);
      }
      if (after) {
        AppendNames(new_names, *after, to);
      }
    }
    if (moved) {
      ForEachIndex(change.oid, [&](const Object& index) {
        if (!is_changed(index.header.oid)) {
          AppendNames(old_names, index, before->header.parent);
          AppendNames(new_names, index, after->header.parent);
        }
      });
    }
    if (same) {
      continue;
    }
    if (before) {
      AppendParts(old_parts, *before);
      AppendColumns(old_columns, *before);
    }
    if (after) {
      AppendParts(new_parts, *after);
      AppendColumns(new_columns, *after);
    }
  }
  ExchangeOwners(next->_parts, std::move(old_parts), std::move(new_parts));
  ExchangeOwners(next->_columns, std::move(old_columns),
                 std::move(new_columns));
  Exchange<NameAndOidLess>(
    std::move(old_names), std::move(new_names),
    [&](const ObjectName& name) { next->_names.Erase(name.key); },
    [&](ObjectName name) {
      const auto& object = next->Find(name.oid);
      if (next->_names.Find(name.key)) {
        ThrowConcurrentUpdate(
          object ? object->header.name
                 : next->Find(next->ObjectOfPart(name.oid))->header.name);
      }
      const auto kind = object && SetOf(object->header.kind) == name.key.set
                          ? object->header.kind
                          : Kind::None;
      next->_names.Put(std::move(name.key), {name.oid, kind});
    });

  std::vector<ReferenceKey> old_references;
  std::vector<ReferenceKey> new_references;
  for (const auto& change : changes) {
    const auto& before = Find(change.oid);
    if (SameDefinition(before, change.after) &&
        RefersToTheSame(before->header, change.after->header)) {
      continue;
    }
    if (before) {
      AppendReferences(old_references, *before, *this);
    }
    if (change.after) {
      AppendReferences(new_references, *change.after, *next);
    }
  }
  Exchange(
    std::move(old_references), std::move(new_references),
    [&](const ReferenceKey& key) { next->_references.Erase(key); },
    [&](const ReferenceKey& key) { next->_references.Put(key, {}); });

  if (roles) {
    next->_roles = RolesOf(*next);
  }
  return next;
}

}  // namespace sdb::catalog
