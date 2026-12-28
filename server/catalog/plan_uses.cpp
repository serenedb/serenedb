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

#include "server/catalog/plan_uses.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <tuple>
#include <utility>

#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/transaction.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace sdb::catalog {
namespace {

bool Same(const SearchPathPtr& used, const SearchPathPtr& now) noexcept {
  return used == now || (used && now && *used == *now);
}

template<typename T, typename Key>
void Deduplicate(std::vector<T>& values, Key&& key) {
  irs::containers::SortUnique(
    values, [&](const T& a, const T& b) { return key(a) < key(b); },
    [&](const T& a, const T& b) { return key(a) == key(b); });
}

template<typename Each>
void ForEachOverload(const CatalogVersion& version, Oid schema,
                     std::string_view name, Each&& each) {
  version.ForEachFunction(schema, name, [&](const ObjectPtr& function) {
    each(function->header.oid);
  });
}

template<typename Each>
void ForEachReferring(const CatalogView& view, Oid referenced, Kind kind,
                      Each&& each) {
  Oid last = 0;
  const auto visit = [&](const ReferenceKey& key) {
    if (key.object != last) {
      last = key.object;
      each(last);
    }
  };
  view.Stored().ForEachReference(referenced, kind, visit);
  view.Session().ForEachReference(referenced, kind, visit);
}

template<typename Walk>
bool Finds(std::span<const Oid> expected, Walk&& walk) {
  bool same = true;
  walk([&](Oid found) {
    same = same && !expected.empty() && expected.front() == found;
    if (same) {
      expected = expected.subspan(1);
    }
  });
  return same && expected.empty();
}

}  // namespace

PlanUses::Numbers::Numbers(duckdb::ClientContext& context)
  : stored{ConnectionContext::Get(context).View().Stored().Number()},
    newest{ConnectionContext::Get(context).View().Newest().Number()},
    session{ConnectionContext::Get(context).View().Session().Number()},
    settings{ConnectionContext::Get(context).Session().SettingsNumber()},
    global_settings{irs::Runtime::Get().Config().user_settings.Version()},
    current{ConnectionContext::Get(context).Session().Place(),
            ConnectionContext::Get(context).Session().Path()},
    session_role{ConnectionContext::Get(context).Session().SessionRole()},
    current_role{ConnectionContext::Get(context).Session().CurrentRole()} {}

PlanUses::PlanUses(duckdb::ClientContext& context)
  : _numbers{context},
    _stored{&ConnectionContext::Get(context).View().Stored()},
    _session{&ConnectionContext::Get(context).View().Session()} {}

void PlanUses::NoteObject(const Object& object) {
  const auto oid = object.header.oid;
  if (IsBuiltin(oid)) {
    return;
  }
  const auto* known = Known(oid);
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
                             std::string_view name) {
  if (&version == _stored || &version == _session) {
    auto& used = _functions.emplace_back(schema, std::string{name});
    ForEachOverload(version, schema, name, [&](Oid oid) {
      used.found.push_back(oid);
      NoteObject(*version.Find(oid));
    });
  }
}

void PlanUses::NoteList(const CatalogView& view, Oid referenced, Kind kind) {
  if (!IsBuiltin(referenced)) {
    auto& used = _lists.emplace_back(referenced, kind);
    ForEachReferring(view, referenced, kind, [&](Oid oid) {
      used.found.push_back(oid);
      NoteObject(view.Get(oid));
    });
  }
}

void PlanUses::NoteRight(const RoleAccess& role, const Object& object,
                         AclMode use) {
  if (!role.IsSystem()) {
    _rights.push_back({
      .role = role.role,
      .role_database = role.database,
      .object = object.header.oid,
      .use = use,
    });
  }
}

void PlanUses::NoteMissing(const RoleAccess& role, const Object& object,
                           AclMode use) {
  const auto oid = object.header.oid;
  if (Known(oid) == &object) {
    _rights.push_back({
      .role = role.role,
      .role_database = role.database,
      .object = oid,
      .is_missing = true,
      .use = use,
    });
  }
}

void PlanUses::NoteRight(const RoleAccess& role, const Object& relation,
                         std::span<const Oid> columns, AclMode use) {
  if (!role.IsSystem()) {
    _rights.push_back({
      .role = role.role,
      .role_database = role.database,
      .object = relation.header.oid,
      .of_columns = true,
      .use = use,
      .columns = {columns.begin(), columns.end()},
    });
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
    relation.running
      ? relation
      : ConnectionContext::Get(context).View().Get(relation.header.parent);
  auto& used = _data.emplace_back(holder.header.oid, scan);
  if (const auto* version =
        ConnectionContext::Get(context).Transaction().Writes().CommittedVersion(
          holder.RunningAs<search::Store>())) {
    used.written = version->written;
    used.arranged = version->arranged;
  }
}

void PlanUses::NoteSetting(std::string_view name, const duckdb::Value& value) {
  _named_settings.emplace_back(std::string{name}, value);
}

void PlanUses::Finish(duckdb::ClientContext& context) {
  Deduplicate(_objects, [](const UsedObject& used) { return used.oid; });
  irs::containers::SortUnique(_owners);
  Deduplicate(_names, [](const UsedName& used) {
    return std::pair{used.session, static_cast<NameView>(used.name)};
  });
  Deduplicate(_functions, [](const UsedFunctions& used) {
    return std::pair{used.schema, std::string_view{used.name}};
  });
  Deduplicate(_lists, [](const UsedList& used) {
    return std::pair{used.referenced, used.kind};
  });
  irs::containers::SortUnique(_rights);
  irs::containers::SortUnique(_remotes);
  _definitions.reserve(_objects.size());
  for (const auto& used : _objects) {
    _definitions.push_back(
      ConnectionContext::Get(context).View().Get(used.oid).definition);
  }
  for (size_t i = 0; i != settings.size(); ++i) {
    for (auto word = settings[i]; word != 0; word &= word - 1) {
      const auto index =
        static_cast<uint32_t>(i * kBits + std::countr_zero(word));
      _settings.emplace_back(index,
                             duckdb::Settings::Find(context, index).value);
    }
  }
  _outdated.store(irs::Runtime::Get().Config().user_settings.Version() !=
                    _numbers.global_settings,
                  std::memory_order_relaxed);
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
                          return Finds(used.found, [&](const auto& each) {
                            ForEachOverload(view.VersionOf(used.schema),
                                            used.schema, used.name, each);
                          });
                        }) &&
         absl::c_all_of(_lists, [&](const UsedList& used) {
           return Finds(used.found, [&](const auto& each) {
             ForEachReferring(view, used.referenced, used.kind, each);
           });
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
           return ConnectionContext::Get(context).TryGetCurrentSetting(
                    used.name, value) &&
                  duckdb::Value::NotDistinctFrom(value, used.value);
         });
}

bool PlanUses::SameRights(const CatalogView& view) const {
  return absl::c_all_of(_rights, [&](const UsedRight& used) {
    const auto& object = view.Find(used.object);
    const auto* role = view.Role(used.role, used.role_database);
    const bool is_given =
      object && role &&
      (used.of_columns ? Check(view, *role, *object, used.columns, used.use)
                       : Check(view, *role, *object, used.use));
    return is_given != used.is_missing;
  });
}

bool PlanUses::SameRemotes(duckdb::ClientContext& context) const {
  return absl::c_all_of(_remotes, [&](const UsedRemote& used) {
    const auto& server =
      ConnectionContext::Get(context).View().Find(used.server);
    return server && HoldsRemote(context, *server, used.number);
  });
}

bool PlanUses::SameData(duckdb::ClientContext& context) const {
  const auto& view = ConnectionContext::Get(context).View();
  auto& writes = ConnectionContext::Get(context).Transaction().Writes();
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
  if (_outdated.load(std::memory_order_relaxed)) {
    return false;
  }
  Numbers now{context};
  if (now != _numbers) {
    const auto& view = ConnectionContext::Get(context).View();
    if (elsewhere || !SameSession(now) || !SameObjects(view) ||
        !SameNames(view) || !SameSettings(context) || !SameRights(view)) {
      return false;
    }
    _numbers = std::move(now);
  }
  return SameRemotes(context) && SameData(context);
}

}  // namespace sdb::catalog
