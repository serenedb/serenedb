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

#include "catalog/version.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <atomic>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>
#include <utility>
#include <variant>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/names.h"
#include "catalog/references.h"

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

[[noreturn]] void ThrowConcurrent(std::string_view name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
    ERR_MSG("could not serialize access due to concurrent update",
            name.empty() ? "" : " of \"", name, name.empty() ? "" : "\""));
}

bool SameHalves(const Object& a, const Object& b) {
  return a.definition == b.definition && a.header == b.header;
}

void DropPartsOfMissingColumns(Object& object) {
  std::erase_if(object.header.parts, [&](const Part& part) {
    const auto is_part = [&](const auto& column) {
      return column.oid == part.oid;
    };
    if (const auto* table = object.If<TableDefinition>()) {
      return absl::c_none_of(table->columns, is_part);
    }
    return false;
  });
}

ObjectPtr Merged(const ObjectPtr& started, const ObjectPtr& newest,
                 ObjectPtr mine) {
  const bool header = mine->header != started->header;
  const bool definition = mine->definition != started->definition;
  if ((header && newest->header != started->header) ||
      (definition && newest->definition != started->definition)) {
    ThrowConcurrent(started->header.name);
  }
  if (header && definition) {
    return mine;
  }
  auto merged = std::make_shared<Object>(*newest);
  if (header) {
    merged->header = mine->header;
  } else if (definition) {
    merged->definition = mine->definition;
    merged->running = mine->running;
  }
  DropPartsOfMissingColumns(*merged);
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
  std::vector<ObjectPtr> roles;
  std::vector<ObjectPtr> memberships;
  std::vector<ObjectPtr> databases;
  const auto add = [&](const CatalogVersion& from) {
    from.ForEachIn(0, NameSet::Roles,
                   [&](std::string_view, const ObjectPtr& role) {
                     roles.push_back(role);
                   });
    from.ForEachIn(0, NameSet::Memberships,
                   [&](std::string_view, const ObjectPtr& membership) {
                     memberships.push_back(membership);
                   });
  };
  if (const auto& builtins = Builtins::Get(); builtins.Closed()) {
    add(builtins.Version());
  }
  add(version);
  version.ForEachIn(0, NameSet::Places,
                    [&](std::string_view, const ObjectPtr& place) {
                      if (place->header.kind == Kind::Database) {
                        databases.push_back(place);
                      }
                    });
  return std::make_shared<const RoleGraph>(roles, memberships, databases);
}

template<typename T, typename Less, typename Erase, typename Put>
void Exchange(std::vector<T> before, std::vector<T> after, Less less,
              Erase erase, Put put) {
  absl::c_sort(before, less);
  absl::c_sort(after, less);
  std::vector<T> changed;
  absl::c_set_difference(before, after, std::back_inserter(changed), less);
  for (auto& entry : changed) {
    erase(entry);
  }
  changed.clear();
  absl::c_set_difference(after, before, std::back_inserter(changed), less);
  for (auto& entry : changed) {
    put(std::move(entry));
  }
}

template<typename T>
void Append(std::vector<T>& to, std::vector<T> from) {
  irs::containers::ReserveMore(to, from.size());
  absl::c_move(from, std::back_inserter(to));
}

}  // namespace

CatalogVersion::CatalogVersion()
  : _number{NextNumber()}, _roles{[] {
      static const auto kNone = std::make_shared<const RoleGraph>(
        std::span<const ObjectPtr>{}, std::span<const ObjectPtr>{},
        std::span<const ObjectPtr>{});
      return kNone;
    }()} {}

const ObjectPtr& CatalogVersion::Find(Oid oid) const noexcept {
  static const ObjectPtr kNone;
  const auto* object = _objects.Find(oid);
  return object ? *object : kNone;
}

Oid CatalogVersion::Find(const NameView& name) const noexcept {
  const auto* oid = _names.Find(name);
  return oid ? *oid : 0;
}

Oid CatalogVersion::ObjectOfPart(Oid part) const noexcept {
  const auto* object = _parts.Find(part);
  return object ? *object : 0;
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

std::shared_ptr<const CatalogVersion> CatalogVersion::With(
  std::span<const Operation> operations) const {
  return With(Newest(operations), false);
}

std::shared_ptr<const CatalogVersion> CatalogVersion::With(
  std::span<const Operation> operations, const CatalogVersion& base) const {
  auto changes = Newest(operations);
  std::erase_if(changes, [&](Change& change) {
    const auto& started = base.Find(change.oid);
    const auto& newest = Find(change.oid);
    if (started == newest) {
      return !started && !change.after;
    }
    SDB_ASSERT(started);
    if (!newest) {
      ThrowConcurrent(started->header.name);
    }
    if (change.after) {
      change.after = Merged(started, newest, std::move(change.after));
    } else if (!SameHalves(*started, *newest)) {
      ThrowConcurrent(started->header.name);
    }
    return false;
  });
  return With(std::move(changes), true);
}

std::vector<CatalogVersion::Change> CatalogVersion::Newest(
  std::span<const Operation> operations) {
  std::vector<Change> changes;
  changes.reserve(operations.size());
  for (const auto& operation : operations) {
    if (const auto* put = std::get_if<Put>(&operation)) {
      changes.emplace_back(put->object->header.oid, put->object);
    } else if (const auto* drop = std::get_if<Drop>(&operation)) {
      changes.emplace_back(drop->oid);
    }
  }
  absl::c_stable_sort(changes, [](const Change& a, const Change& b) {
    return a.oid < b.oid;
  });
  auto last = changes.begin();
  for (auto it = changes.begin(); it != changes.end(); ++it) {
    if (const auto next = it + 1;
        next == changes.end() || next->oid != it->oid) {
      if (last != it) {
        *last = std::move(*it);
      }
      ++last;
    }
  }
  changes.erase(last, changes.end());
  return changes;
}

std::shared_ptr<const CatalogVersion> CatalogVersion::With(
  std::vector<Change> changes, bool concurrent) const {
  auto next = std::make_shared<CatalogVersion>(*this);
  next->_number = NextNumber();
  std::erase_if(changes, [&](const Change& change) {
    return change.after == Find(change.oid);
  });
  for (const auto& change : changes) {
    if (change.after) {
      next->_objects.Put(change.oid, change.after);
    } else {
      next->_objects.Erase(change.oid);
    }
  }

  std::vector<ObjectName> old_names;
  std::vector<ObjectName> new_names;
  std::vector<PartOwner> old_parts;
  std::vector<PartOwner> new_parts;
  bool roles = false;
  const auto is_changed = [&](Oid oid) {
    const auto it = absl::c_lower_bound(
      changes, oid,
      [](const Change& change, Oid value) { return change.oid < value; });
    return it != changes.end() && it->oid == oid;
  };
  const auto move_indexes = [&](const Header& before, Oid to) {
    ForEachReference(before.oid, [&](const ReferenceKey& key) {
      if (key.kind != Kind::Index || is_changed(key.object)) {
        return;
      }
      const auto& index = *Find(key.object);
      if (index.header.parent == before.oid) {
        Append(old_names, NamesOf(index, before.parent));
        Append(new_names, NamesOf(index, to));
      }
    });
  };
  for (const auto& change : changes) {
    const auto* before = Find(change.oid).get();
    const auto* after = change.after.get();
    roles |= ChangesRoles(before, after);
    if (before && after && before->definition == after->definition &&
        before->header.name == after->header.name &&
        before->header.parent == after->header.parent) {
      if (before->header.kind == Kind::Index) {
        Append(old_names, NamesOf(*before, SchemaOf(*before)));
        Append(new_names, NamesOf(*after, next->SchemaOf(*after)));
      }
      continue;
    }
    if (before) {
      Append(old_names, NamesOf(*before, SchemaOf(*before)));
      for (const auto part : PartsOf(*before)) {
        old_parts.emplace_back(part, change.oid);
      }
    }
    if (after) {
      Append(new_names, NamesOf(*after, next->SchemaOf(*after)));
      for (const auto part : PartsOf(*after)) {
        new_parts.emplace_back(part, change.oid);
      }
    }
    if (before && after && before->header.parent != after->header.parent) {
      move_indexes(before->header, after->header.parent);
    }
  }

  Exchange(
    std::move(old_names), std::move(new_names),
    [](const ObjectName& a, const ObjectName& b) {
      return std::pair{NameView{a.key}, a.oid} <
             std::pair{NameView{b.key}, b.oid};
    },
    [&](const ObjectName& name) { next->_names.Erase(NameView{name.key}); },
    [&](ObjectName name) {
      if (next->_names.Find(NameView{name.key})) {
        const auto& taken = next->Find(name.oid);
        const auto& object =
          taken ? taken : next->Find(*next->_parts.Find(name.oid));
        SDB_ASSERT(concurrent);
        ThrowConcurrent(object->header.name);
      }
      next->_names.Put(std::move(name.key), name.oid);
    });
  Exchange(
    std::move(old_parts), std::move(new_parts), std::less<>{},
    [&](const PartOwner& part) { next->_parts.Erase(part.part); },
    [&](const PartOwner& part) { next->_parts.Put(part.part, part.object); });

  std::vector<ReferenceKey> old_references;
  std::vector<ReferenceKey> new_references;
  const auto add = [](std::vector<ReferenceKey>& to, const Object& object,
                      const CatalogVersion& version) {
    const auto& header = object.header;
    for (const auto& use : UsesOf(object)) {
      to.emplace_back(use.referenced, header.kind, header.oid, use.part);
      if (const auto owner = version.ObjectOfPart(use.referenced);
          owner != 0 && owner != header.oid) {
        to.emplace_back(owner, header.kind, header.oid, use.part);
      }
    }
  };
  for (const auto& change : changes) {
    if (const auto& before = Find(change.oid)) {
      add(old_references, *before, *this);
    }
    if (change.after) {
      add(new_references, *change.after, *next);
    }
  }
  Exchange(
    std::move(old_references), std::move(new_references), std::less<>{},
    [&](const ReferenceKey& key) { next->_references.Erase(key); },
    [&](const ReferenceKey& key) { next->_references.Put(key, {}); });

  if (roles) {
    next->_roles = RolesOf(*next);
  }
  return next;
}

}  // namespace sdb::catalog
