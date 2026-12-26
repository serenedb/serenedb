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

#include "catalog/plan_uses.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <iresearch/main/config.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/assert.hpp>
#include <tuple>
#include <utility>

#include "catalog/relation.hpp"
#include "catalog/rights.hpp"
#include "catalog/session.hpp"
#include "catalog/source.hpp"
#include "catalog/transaction.hpp"
#include "connector/relation_plan.hpp"
#include "search/store.hpp"
#include "search/writes.hpp"

namespace sdb::catalog {
namespace {

bool Same(const SearchPathPtr& used, const SearchPathPtr& now) noexcept {
  return used == now || (used && now && *used == *now);
}

template<typename T, typename Key>
void Deduplicate(std::vector<T>& values, Key&& key) {
  absl::c_stable_sort(values,
                      [&](const T& a, const T& b) { return key(a) < key(b); });
  const auto [first, last] = std::ranges::unique(
    values, [&](const T& a, const T& b) { return key(a) == key(b); });
  values.erase(first, last);
}

template<typename T>
void Deduplicate(std::vector<T>& values) {
  Deduplicate(values, [](const T& value) -> const T& { return value; });
}

std::vector<Oid> OverloadsOf(const CatalogVersion& version, Oid schema,
                             std::string_view name) {
  std::vector<Oid> found;
  version.ForEachFunction(schema, name, [&](const ObjectPtr& function) {
    found.push_back(function->header.oid);
  });
  return found;
}

std::vector<Oid> Referring(const CatalogView& view, Oid referenced, Kind kind) {
  std::vector<Oid> found;
  const auto add = [&](const ReferenceKey& key) {
    if (found.empty() || found.back() != key.object) {
      found.push_back(key.object);
    }
  };
  view.Stored().ForEachReference(referenced, kind, add);
  view.Session().ForEachReference(referenced, kind, add);
  return found;
}

}  // namespace

PlanUses::Numbers::Numbers(duckdb::ClientContext& context)
  : stored{context.View().Stored().Number()},
    newest{context.View().Newest().Number()},
    session{context.View().Session().Number()},
    settings{context.Session().SettingsNumber()},
    global_settings{irs::Runtime::Get().Config().user_settings.Version()},
    current{context.Session().Place(), context.Session().Path()},
    session_role{context.Session().SessionRole()},
    current_role{context.Session().CurrentRole()} {}

PlanUses::PlanUses(duckdb::ClientContext& context)
  : _numbers{context},
    _stored{&context.View().Stored()},
    _session{&context.View().Session()} {}

void PlanUses::NoteObject(const Object& object) {
  const auto oid = object.header.oid;
  if (IsBuiltin(oid)) {
    return;
  }
  const auto& known = (IsSession(oid) ? *_session : *_stored).Find(oid);
  if (known && known->definition == object.definition) {
    _objects.emplace_back(oid, object.definition.get());
  }
}

void PlanUses::NoteOwner(const CatalogView& view, const Object& object) {
  if (!IsBuiltin(object.header.oid)) {
    _owners.emplace_back(object.header.oid, view.OwnerOf(object));
  }
}

void PlanUses::NoteName(const CatalogVersion& version, const NameView& name,
                        Oid found) {
  if (&version == _stored || &version == _session) {
    _names.emplace_back(
      NameKey{.scope = name.scope, .set = name.set, .name{name.name}}, found,
      &version == _session);
  }
}

void PlanUses::NoteFunctions(const CatalogVersion& version, Oid schema,
                             std::string_view name, bool sees) {
  if (&version == _stored || &version == _session) {
    auto found = sees ? OverloadsOf(version, schema, name) : std::vector<Oid>{};
    for (const auto oid : found) {
      NoteObject(*version.Find(oid));
    }
    _functions.emplace_back(schema, std::string{name}, std::move(found));
  }
}

void PlanUses::NoteList(const CatalogView& view, Oid referenced, Kind kind) {
  if (!IsBuiltin(referenced)) {
    auto found = Referring(view, referenced, kind);
    for (const auto oid : found) {
      NoteObject(view.Get(oid));
    }
    _lists.emplace_back(referenced, kind, std::move(found));
  }
}

void PlanUses::NoteRight(const RoleAccess& role, const Object& object,
                         AclMode use) {
  if (!role.IsSystem()) {
    _rights.emplace_back(role.role, role.database, object.header.oid, use);
  }
}

void PlanUses::NoteRight(const RoleAccess& role, const Object& relation,
                         std::span<const Oid> columns, AclMode use) {
  if (!role.IsSystem()) {
    _rights.emplace_back(role.role, role.database, relation.header.oid, use,
                         true,
                         std::vector<Oid>{columns.begin(), columns.end()});
  }
}

void PlanUses::NoteRemote(Oid server, uint64_t number) {
  _remotes.emplace_back(server, number);
}

void PlanUses::NoteWrittenInPlace(
  const Object& table, std::span<const duckdb::PhysicalIndex> columns) {
  _written_in_place.emplace_back(
    table.header.oid,
    std::vector<duckdb::PhysicalIndex>{columns.begin(), columns.end()});
}

void PlanUses::NoteData(duckdb::ClientContext& context, const Object& relation,
                        duckdb::TableIndex scan) {
  const auto& holder =
    relation.running ? relation : context.View().Get(relation.header.parent);
  auto& used = _data.emplace_back(holder.header.oid, scan);
  if (const auto* version = context.Transaction().Writes().CommittedVersion(
        holder.RunningAs<search::Store>())) {
    used.written = version->written;
    used.arranged = version->arranged;
  }
}

void PlanUses::NoteSetting(uint32_t index) noexcept {
  _read_settings[index / kBits] |= uint64_t{1} << (index % kBits);
}

void PlanUses::NoteSetting(std::string_view name, const duckdb::Value& value) {
  _named_settings.emplace_back(std::string{name}, value);
}

void PlanUses::Finish(duckdb::ClientContext& context) {
  Deduplicate(_objects, [](const UsedObject& used) { return used.oid; });
  Deduplicate(_owners);
  const auto unseen_first = [](const auto& a, const auto& b) {
    return a.found < b.found;
  };
  absl::c_sort(_names, unseen_first);
  absl::c_sort(_functions, unseen_first);
  Deduplicate(_names, [](const UsedName& used) {
    return std::pair{used.session, static_cast<NameView>(used.name)};
  });
  Deduplicate(_functions, [](const UsedFunctions& used) {
    return std::pair{used.schema, std::string_view{used.name}};
  });
  Deduplicate(_lists, [](const UsedList& used) {
    return std::pair{used.referenced, used.kind};
  });
  Deduplicate(_rights);
  Deduplicate(_remotes);
  _definitions.reserve(_objects.size());
  for (const auto& used : _objects) {
    _definitions.push_back(context.View().Get(used.oid).definition);
  }
  for (size_t i = 0; i != _read_settings.size(); ++i) {
    for (auto word = _read_settings[i]; word != 0; word &= word - 1) {
      const auto index =
        static_cast<uint32_t>(i * kBits + std::countr_zero(word));
      _settings.emplace_back(index,
                             duckdb::Settings::Find(context, index).value);
    }
  }
  _outdated = irs::Runtime::Get().Config().user_settings.Version() !=
              _numbers.global_settings;
}

bool PlanUses::SameSession(const Numbers& now) const noexcept {
  return now.session_role == _numbers.session_role &&
         now.current_role == _numbers.current_role &&
         now.current.place == _numbers.current.place &&
         Same(_numbers.current.path, now.current.path);
}

bool PlanUses::SameObjects(const CatalogView& view) const {
  return absl::c_all_of(_objects,
                        [&](const UsedObject& used) {
                          const auto& object = view.Find(used.oid);
                          return object &&
                                 object->definition.get() == used.definition;
                        }) &&
         absl::c_all_of(_owners, [&](const UsedOwner& used) {
           const auto& object = view.Find(used.object);
           return object && view.OwnerOf(*object) == used.owner;
         });
}

bool PlanUses::SameNames(const CatalogView& view) const {
  return absl::c_all_of(_names,
                        [&](const UsedName& used) {
                          const auto& version =
                            used.session ? view.Session() : view.Stored();
                          return version.Find(used.name) == used.found;
                        }) &&
         absl::c_all_of(_functions,
                        [&](const UsedFunctions& used) {
                          return OverloadsOf(view.VersionOf(used.schema),
                                             used.schema,
                                             used.name) == used.found;
                        }) &&
         absl::c_all_of(_lists, [&](const UsedList& used) {
           return Referring(view, used.referenced, used.kind) == used.found;
         });
}

bool PlanUses::SameSettings(duckdb::ClientContext& context) const {
  return absl::c_all_of(_settings,
                        [&](const UsedSetting& used) {
                          return duckdb::Value::NotDistinctFrom(
                            duckdb::Settings::Find(context, used.index).value,
                            used.value);
                        }) &&
         absl::c_all_of(_named_settings, [&](const NamedSetting& used) {
           duckdb::Value value;
           return context.TryGetCurrentSetting(used.name, value) &&
                  duckdb::Value::NotDistinctFrom(value, used.value);
         });
}

bool PlanUses::HasRights(const CatalogView& view) const {
  return absl::c_all_of(_rights, [&](const UsedRight& used) {
    const auto& object = view.Find(used.object);
    if (!object) {
      return false;
    }
    const auto* role = view.Role(used.role, used.role_database);
    return role && (used.of_columns
                      ? Check(view, *role, *object, used.columns, used.use)
                      : Check(view, *role, *object, used.use));
  });
}

bool PlanUses::SameRemotes(duckdb::ClientContext& context) const {
  return absl::c_all_of(_remotes, [&](const UsedRemote& used) {
    const auto& server = context.View().Find(used.server);
    return server && HoldsRemote(context, *server, used.number);
  });
}

bool PlanUses::SameData(duckdb::ClientContext& context) const {
  const auto& view = context.View();
  auto& writes = context.Transaction().Writes();
  const bool any_data = _points_only && !_depends_on_data;
  const auto same = [&](const UsedData& used) {
    const auto* now = writes.CommittedVersion(
      view.Get(used.relation).RunningAs<search::Store>());
    return now && (any_data || used.written == now->written) &&
           (!_depends_on_segments || used.arranged == now->arranged);
  };
  return ((any_data && !_depends_on_segments) || absl::c_all_of(_data, same)) &&
         absl::c_all_of(_written_in_place, [&](const WrittenInPlace& used) {
           const LocalRelation table{
             .version = &view.VersionOf(used.table),
             .object = view.Find(used.table).get(),
           };
           return connector::UpdatesInPlace(context, table, used.columns);
         });
}

bool PlanUses::Holds(duckdb::ClientContext& context) {
  if (_outdated) {
    return false;
  }
  Numbers now{context};
  if (now != _numbers) {
    const auto& view = context.View();
    if (_reads_elsewhere || !SameSession(now) || !SameObjects(view) ||
        !SameNames(view) || !SameSettings(context) || !HasRights(view)) {
      return false;
    }
    _numbers = std::move(now);
  }
  return SameRemotes(context) && SameData(context);
}

}  // namespace sdb::catalog
