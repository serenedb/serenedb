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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <limits>
#include <utility>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/table.hpp"
#include "server/catalog/transactions.hpp"
#include "server/session/connection_context.hpp"

using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::Object;
using sdb::catalog::ObjectPtr;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr size_t Bit(Kind kind) noexcept { return std::to_underlying(kind); }

std::string_view ScanPrefix(const SystemCondition<std::string>& condition) {
  if (!condition.lower || !condition.upper) {
    return {};
  }
  const std::string_view lower = condition.lower->value;
  const std::string_view upper = condition.upper->value;
  const auto common =
    static_cast<size_t>(absl::c_mismatch(lower, upper).first - lower.begin());
  if (!condition.upper->inclusive && common + 1 == lower.size() &&
      upper.size() == lower.size() &&
      static_cast<unsigned char>(upper[common]) ==
        static_cast<unsigned char>(lower[common]) + 1) {
    return lower;
  }
  return lower.substr(0, common);
}

bool OwnerKeyed(const SystemCondition<int64_t>& numbers) {
  return numbers.keys && !absl::c_binary_search(*numbers.keys, int64_t{0});
}

bool FindsObjects(const SystemIndex& index) noexcept {
  return index.lookup == SystemLookup::Object ||
         index.lookup == SystemLookup::Dependents;
}

void DropRepeated(std::vector<SystemFound>& found) {
  irs::containers::FlatHashSet<const Object*> seen;
  seen.reserve(found.size());
  std::erase_if(found, [&](const SystemFound& each) {
    return !seen.insert(each.object).second;
  });
}

}  // namespace

void SystemScan::AddAreas() {
  const auto& view = ConnectionContext::Get(_context).View();
  const auto& session = ConnectionContext::Get(_context).Session();
  _areas.emplace_back(view, catalog::Builtins::Get().Version(), _role, 0);
  if (auto directory = DirectoryView(_context, _place)) {
    const auto& own = _views.emplace_back(*std::move(directory));
    auto& area = _areas.emplace_back(own, own.Stored(),
                                     catalog::RoleAccess::System(), _place);
    area.owner =
      std::max(view.OwnerOf(view.Get(_place)), catalog::kBootstrapRole);
    area.lasting = false;
  } else {
    const auto& place = view.Find(_place);
    const bool lists = place && place->header.kind == Kind::Database;
    const bool own = catalog::IsSession(_place);
    _areas.emplace_back(view, view.Stored(), _role, lists && !own ? _place : 0);
    if (lists && own) {
      _areas.emplace_back(view, view.Session(), _role, _place);
    }
  }
  if (_place == session.Place()) {
    _areas.emplace_back(view, view.Session(), _role, 0).temporary_schema =
      absl::StrCat(kTemporarySchemaPrefix, session.Number());
  }
}

void SystemScan::AddOtherSessions() {
  if (std::exchange(_has_other_sessions, true)) {
    return;
  }
  const auto own = ConnectionContext::Get(_context).Session().Number();
  auto& transactions = catalog::Transactions::Get();
  for (const auto& session : transactions.Sessions()) {
    if (session.login != _place || session.number == own || !session.objects) {
      continue;
    }
    const auto& view =
      _views.emplace_back(ConnectionContext::Get(_context).View().WithSession(
        session.objects->chain.Latest(transactions.SharedWalks())));
    auto& area = _areas.emplace_back(view, view.Session(), _role, 0);
    area.temporary_schema =
      absl::StrCat(kTemporarySchemaPrefix, session.number);
    area.lasting = false;
  }
}

const SystemIndex* SystemScan::Choose(std::span<const SystemIndex> indexes,
                                      size_t name_probes) const {
  const SystemIndex* chosen = nullptr;
  auto fewest = std::numeric_limits<size_t>::max();
  for (const auto& index : indexes) {
    const auto* filter = FilterOf(index.column);
    if (!filter || !FindsObjects(index)) {
      continue;
    }
    const auto probes =
      OwnerKeyed(filter->numbers) ? filter->numbers.keys->size()
      : filter->texts.keys        ? filter->texts.keys->size() * name_probes
                                  : fewest;
    if (probes < fewest) {
      chosen = &index;
      fewest = probes;
    }
  }
  return chosen;
}

std::string_view SystemScan::NamePrefix(
  std::span<const SystemIndex> indexes) const {
  for (const auto& index : indexes) {
    if (index.lookup != SystemLookup::Object ||
        _table.Sql().columns[index.column].physical !=
          duckdb::PhysicalType::VARCHAR) {
      continue;
    }
    if (const auto* filter = FilterOf(index.column)) {
      return ScanPrefix(filter->texts);
    }
  }
  return {};
}

std::bitset<256> SystemScan::Wanted(const CatalogSource& source) const {
  std::bitset<256> wanted;
  for (const auto kind : source.kinds) {
    wanted.set(Bit(kind));
  }
  for (const auto& index : source.indexes) {
    if (index.lookup != SystemLookup::Kind || !Filtered(index.column)) {
      continue;
    }
    const bool chars =
      _table.Sql().columns[index.column].type == irs::pg::kChar;
    for (const auto kind : source.kinds) {
      if (absl::c_none_of(index.kinds, [&](const SystemKinds& row) {
            return absl::c_linear_search(row.kinds, kind) &&
                   (chars ? Passes(index.column, static_cast<char>(row.value))
                          : Passes(index.column, row.value));
          })) {
        wanted.reset(Bit(kind));
      }
    }
  }
  if (_rejecting == 0) {
    return wanted;
  }
  for (const auto kind : source.kinds) {
    bool declared = false;
    bool possible = false;
    for (const auto& shape : _table.Shapes()) {
      if (shape.kind == kind) {
        declared = true;
        possible = possible || (_rejecting & ~shape.provided) == 0;
      }
    }
    if (declared && !possible) {
      wanted.reset(Bit(kind));
    }
  }
  return wanted;
}

void SystemScan::AddScopes(const CatalogSource& source,
                           SystemObjects& objects) {
  if (source.of_all_sessions) {
    AddOtherSessions();
  }
  const auto namespaces =
    absl::c_find_if(source.indexes, [&](const SystemIndex& index) {
      return index.lookup == SystemLookup::Namespace;
    });
  const auto allows = [&](SystemArea& area, const Object& schema) {
    if (namespaces == source.indexes.end()) {
      return true;
    }
    const auto column = namespaces->column;
    if (_table.Sql().columns[column].physical !=
        duckdb::PhysicalType::VARCHAR) {
      return Allows(column, schema.header.oid);
    }
    _area = &area;
    return Allows(column, SchemaName(schema));
  };
  const catalog::CatalogVersion* last = nullptr;
  for (auto& area : _areas) {
    if (area.IsBuiltin() && !source.builtin) {
      continue;
    }
    switch (source.scope) {
      case SystemScope::Instance:
        if (std::exchange(last, &area.version) != &area.version) {
          objects.scopes.emplace_back(&area, 0);
        }
        break;
      case SystemScope::Place:
        if (area.place != 0) {
          objects.scopes.emplace_back(&area, area.place);
        }
        break;
      case SystemScope::Schemas:
        area.version.ForEachIn(
          area.place, NameSet::Schemas,
          [&](std::string_view, const ObjectPtr& schema) {
            if (IsListed(*schema) && allows(area, *schema)) {
              objects.scopes.emplace_back(&area, schema->header.oid);
            }
          });
        break;
    }
  }
}

SystemObjects SystemScan::Resolve(const CatalogSource& source) {
  SystemObjects objects;
  objects.wanted = Wanted(source);
  if (objects.wanted.none()) {
    return objects;
  }
  for (const auto kind : source.kinds) {
    if (!objects.wanted.test(Bit(kind)) ||
        (kind == Kind::Schema && source.scope == SystemScope::Schemas)) {
      continue;
    }
    if (const auto set =
          kind == Kind::Trigger ? NameSet::Relations : catalog::SetOf(kind);
        !absl::c_linear_search(objects.sets, set)) {
      objects.sets.emplace_back(set);
    }
  }
  bool numbers = false;
  bool names = false;
  for (const auto& index : source.indexes) {
    if (const auto* filter = FilterOf(index.column);
        filter && FindsObjects(index)) {
      numbers = numbers || OwnerKeyed(filter->numbers);
      names = names || filter->texts.keys;
    }
  }
  if (names || !numbers) {
    AddScopes(source, objects);
  }
  const auto* index =
    Choose(source.indexes,
           std::max<size_t>(objects.scopes.size() * objects.sets.size(), 1));
  if (!index) {
    objects.prefix = NamePrefix(source.indexes);
    if (objects.prefix.starts_with('_') &&
        objects.wanted.test(Bit(Kind::Type))) {
      objects.prefix = {};
    }
    return objects;
  }
  const auto& filter = *FilterOf(index->column);
  for (const auto& name : filter.texts.Keys()) {
    FindNamed(name, objects);
  }
  for (const auto oid : filter.numbers.Keys()) {
    if (std::in_range<Oid>(oid)) {
      FindOid(source, static_cast<Oid>(oid),
              index->lookup == SystemLookup::Dependents, objects);
    }
  }
  objects.scopes.clear();
  DropRepeated(objects.found);
  return objects;
}

void SystemScan::Collect(SystemObjects& objects,
                         const SystemNames& names) const {
  auto& found = objects.found;
  found.clear();
  const auto& version = names.area->version;
  const bool triggers = objects.wanted.test(Bit(Kind::Trigger));
  const auto add = [&](Oid oid, Kind kind) {
    if (objects.wanted.test(Bit(kind))) {
      found.emplace_back(names.area, version.Find(oid).get());
    }
    if (triggers && (kind == Kind::Table || kind == Kind::View)) {
      version.ForEachOidIn(oid, NameSet::Triggers, [&](Oid trigger, Kind) {
        found.emplace_back(names.area, version.Find(trigger).get());
      });
    }
  };
  if (const auto& schema = version.Find(names.scope);
      schema && schema->header.kind == Kind::Schema) {
    add(names.scope, Kind::Schema);
  }
  for (const auto set : objects.sets) {
    if (objects.prefix.empty() && !triggers) {
      version.ForEachOidIn(
        names.scope, set,
        [&, area = names.area, wanted = objects.wanted](Oid oid, Kind kind) {
          if (wanted.test(Bit(kind))) {
            found.emplace_back(area, version.Find(oid).get());
          }
        });
    } else if (objects.prefix.empty()) {
      version.ForEachOidIn(names.scope, set, add);
    } else {
      version.ForEachStartingWith(
        names.scope, set, objects.prefix, [&](Oid oid) {
          const auto& object = version.Holding(oid);
          add(object->header.oid, object->header.kind);
        });
    }
  }
  if (!objects.prefix.empty()) {
    DropRepeated(found);
  }
}

void SystemScan::FindNamed(std::string_view name,
                           SystemObjects& objects) const {
  const auto& wanted = objects.wanted;
  for (const auto& [area, scope] : objects.scopes) {
    const auto& version = area->version;
    const auto add = [&](const ObjectPtr& object) {
      if (wanted.test(Bit(object->header.kind))) {
        objects.found.emplace_back(area, object.get());
      }
    };
    for (const auto set : objects.sets) {
      if (set == NameSet::Functions) {
        version.ForEachFunction(scope, name, add);
      } else if (const auto oid = version.Find(NameView{scope, set, name})) {
        add(version.Holding(oid));
      }
    }
    if (wanted.test(Bit(Kind::Schema))) {
      const auto& schema = version.Find(scope);
      const std::string_view shown = area->temporary_schema.empty()
                                       ? schema->header.name
                                       : area->temporary_schema;
      if (shown == name) {
        add(schema);
      }
    }
  }
  if (wanted.test(Bit(Kind::Type)) && name.starts_with('_')) {
    FindNamed(name.substr(1), objects);
  }
}

void SystemScan::FindOid(const CatalogSource& source, Oid oid, bool dependents,
                         SystemObjects& objects) {
  const auto lists = [&](const SystemArea& area, const Object& object) {
    return source.scope == SystemScope::Instance ||
           area.version.PlaceOf(object) == area.place;
  };
  const auto add = [&](const ObjectPtr& object) {
    if (!object || !objects.wanted.test(Bit(object->header.kind)) ||
        !IsListed(*object)) {
      return;
    }
    for (auto& area : _areas) {
      if (area.version.Find(object->header.oid) == object &&
          lists(area, *object)) {
        objects.found.emplace_back(&area, object.get());
        return;
      }
    }
  };
  const auto find = [&](size_t first) {
    for (auto i = first; i < _areas.size(); ++i) {
      const auto& area = _areas[i];
      const bool builtin = area.IsBuiltin();
      if (builtin && !source.builtin) {
        continue;
      }
      const auto& whole = area.version.Holding(oid);
      const auto& held = whole ? whole : area.version.HoldingColumn(oid);
      const auto& object = held || !builtin ? held : SystemTableOfRule(oid);
      if (!object || !lists(area, *object)) {
        continue;
      }
      add(object);
      if (dependents) {
        area.view.ForEachReference(object->header.oid,
                                   [&](const catalog::ReferenceKey& reference) {
                                     add(area.view.Find(reference.object));
                                   });
      }
      return true;
    }
    return false;
  };
  if (!find(0) && source.of_all_sessions && catalog::IsSession(oid)) {
    const auto own = _areas.size();
    AddOtherSessions();
    find(own);
  }
}

}  // namespace sdb::pg
