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

#include <compare>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/operation.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/shared_array.hpp"
#include "server/catalog/shared_map.hpp"

namespace sdb::catalog {

inline constexpr char kEndOfFunctionName = '\0';

struct NameView {
  Oid scope = 0;
  NameSet set;
  std::string_view name;

  auto operator<=>(const NameView&) const = default;

  template<typename H>
  friend H AbslHashValue(H state, const NameView& view) {
    return H::combine(std::move(state), view.scope, view.set, view.name);
  }
};

struct NameKey {
  Oid scope = 0;
  NameSet set;
  std::string name;

  bool operator==(const NameKey&) const = default;
  operator NameView() const noexcept { return {scope, set, name}; }
};

struct ReferenceKey {
  Oid referenced = 0;
  Kind kind = Kind::None;
  Oid object = 0;
  Oid part = 0;

  auto operator<=>(const ReferenceKey&) const = default;
};

struct NameLess {
  using is_transparent = void;

  bool operator()(const NameView& a, const NameView& b) const noexcept {
    return a < b;
  }
};

class CatalogVersion final {
 public:
  CatalogVersion();

  uint64_t Number() const noexcept { return _number; }
  const ObjectPtr& Find(Oid oid) const noexcept { return _objects[oid]; }
  Oid Find(const NameView& name) const noexcept;
  Oid ObjectOfPart(Oid part) const noexcept { return _parts[part]; }
  const ObjectPtr& HoldingColumn(Oid column) const noexcept {
    return Find(_columns[column]);
  }
  const ObjectPtr& Holding(Oid oid) const noexcept {
    const auto& object = Find(oid);
    return object ? object : Find(ObjectOfPart(oid));
  }
  Oid OwnerOf(const Object& object) const noexcept;
  Oid SchemaOf(const Object& object) const noexcept;
  Oid PlaceOf(const Object& object) const noexcept;
  const RoleGraph& Roles() const noexcept { return *_roles; }
  const std::shared_ptr<const RoleGraph>& SharedRoles() const noexcept {
    return _roles;
  }

  template<typename Each>
  void ForEach(Each&& each) const {
    _objects.ForEach(each);
  }

  template<typename Each>
  void ForEachOidIn(Oid scope, NameSet set, Each&& each) const {
    ForEachKeyIn(scope, set, [&](std::string_view, Oid oid, Kind kind) {
      each(oid, kind);
    });
  }

  template<typename Each>
  void ForEachIn(Oid scope, NameSet set, Each&& each) const {
    ForEachOidIn(scope, set, [&](Oid oid, Kind) {
      const auto& object = Find(oid);
      each(std::string_view{object->header.name}, object);
    });
  }

  template<typename Each>
  void ForEachNameIn(Oid scope, NameSet set, Each&& each) const {
    ForEachKeyIn(scope, set, [&](std::string_view key, Oid oid, Kind) {
      each(set == NameSet::Functions
             ? key.substr(0, key.find(kEndOfFunctionName))
             : key,
           oid);
    });
  }

  template<typename Each>
  void ForEachStartingWith(Oid scope, NameSet set, std::string_view prefix,
                           Each&& each) const {
    _names.ForEachWhile(
      NameView{scope, set, prefix},
      [=](const NameKey& key) {
        return key.scope == scope && key.set == set &&
               key.name.starts_with(prefix);
      },
      [&](const NameKey&, Named named) { each(named.oid); });
  }

  template<typename Each>
  void ForEachFunction(Oid schema, std::string_view name, Each&& each) const {
    _names.ForEachWhile(
      NameView{schema, NameSet::Functions, name},
      [=](const NameKey& key) {
        return key.scope == schema && key.set == NameSet::Functions &&
               key.name.starts_with(name) &&
               key.name[name.size()] == kEndOfFunctionName;
      },
      [&](const NameKey&, Named named) { each(Find(named.oid)); });
  }

  template<typename Each>
  void ForEachReference(Oid referenced, Each&& each) const {
    _references.ForEachWhile(
      ReferenceKey{.referenced = referenced},
      [=](const ReferenceKey& key) { return key.referenced == referenced; },
      [&](const ReferenceKey& key, Empty) { each(key); });
  }

  template<typename Each>
  void ForEachReference(Oid referenced, Kind kind, Each&& each) const {
    _references.ForEachWhile(
      ReferenceKey{.referenced = referenced, .kind = kind},
      [=](const ReferenceKey& key) {
        return key.referenced == referenced && key.kind == kind;
      },
      [&](const ReferenceKey& key, Empty) { each(key); });
  }

  template<typename Each>
  void ForEachIndex(Oid relation, Each&& each) const {
    ForEachReference(relation, Kind::Index, [&](const ReferenceKey& key) {
      if (const Object& index = *Find(key.object);
          key.part == 0 && index.header.parent == relation) {
        each(index);
      }
    });
  }

  std::shared_ptr<CatalogVersion> With(
    std::span<const Operation> operations) const {
    return Changed(LastOf(operations));
  }
  std::shared_ptr<const CatalogVersion> WithHashedNames() const;
  std::shared_ptr<const CatalogVersion> With(
    std::span<const Operation> operations, const CatalogVersion& base) const;
  void SetRunning(const ObjectPtr& object);

 private:
  struct Empty {};
  struct Named {
    Oid oid = 0;
    Kind kind = Kind::None;
  };
  struct Change {
    Oid oid = 0;
    ObjectPtr after;
  };

  template<typename Each>
  void ForEachKeyIn(Oid scope, NameSet set, Each&& each) const {
    _names.ForEachWhile(
      NameView{scope, set, {}},
      [=](const NameKey& key) { return key.scope == scope && key.set == set; },
      [&](const NameKey& key, Named named) {
        if (named.kind != Kind::None) {
          each(std::string_view{key.name}, named.oid, named.kind);
        }
      });
  }

  static std::vector<Change> LastOf(std::span<const Operation> operations);
  std::shared_ptr<CatalogVersion> Changed(std::vector<Change> changes) const;

  uint64_t _number = 0;
  SharedArray<ObjectPtr> _objects;
  SharedMap<NameKey, Named, NameLess> _names;
  std::shared_ptr<const irs::containers::FlatHashMap<NameView, Oid>> _hashed;
  SharedArray<Oid> _parts;
  SharedArray<Oid> _columns;
  SharedMap<ReferenceKey, Empty> _references;
  std::shared_ptr<const RoleGraph> _roles;
};

using VersionPtr = std::shared_ptr<const CatalogVersion>;

inline Oid FindDatabase(const CatalogVersion& stored,
                        std::string_view name) noexcept {
  const auto& place = stored.Find(stored.Find({0, NameSet::Places, name}));
  return place && place->header.kind == Kind::Database ? place->header.oid : 0;
}

inline const ObjectPtr& FindRole(const CatalogVersion& version,
                                 std::string_view name) noexcept {
  return version.Find(version.Find({0, NameSet::Roles, name}));
}

[[noreturn]] void ThrowConcurrentUpdate(std::string_view changed = {});

}  // namespace sdb::catalog
