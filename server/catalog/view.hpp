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

#include <memory>
#include <span>

#include "iresearch/utils/debug/assert.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/operation.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/version.hpp"

namespace sdb::catalog {

class CatalogView final {
 public:
  CatalogView(VersionPtr stored, VersionPtr session, VersionPtr newest);

  const CatalogVersion& Stored() const noexcept { return *_stored; }
  const CatalogVersion& Session() const noexcept { return *_session; }
  const CatalogVersion& Newest() const noexcept { return *_newest; }

  CatalogView With(std::span<const Operation> operations) const;
  CatalogView WithSession(VersionPtr session) const;

  const CatalogVersion& VersionOf(Oid oid) const noexcept {
    return IsBuiltin(oid)   ? Builtins::Get().Version()
           : IsSession(oid) ? *_session
                            : *_stored;
  }

  const ObjectPtr& Find(Oid oid) const noexcept {
    return VersionOf(oid).Find(oid);
  }
  const Object& Get(Oid oid) const {
    const auto& object = Find(oid);
    SDB_ASSERT(object);
    return *object;
  }
  const ObjectPtr& Holding(Oid oid) const noexcept {
    return VersionOf(oid).Holding(oid);
  }
  const ObjectPtr& HoldingColumn(Oid column) const noexcept {
    return VersionOf(column).HoldingColumn(column);
  }
  const Object& NewestOf(const Object& object) const noexcept {
    const auto oid = object.header.oid;
    if (IsBuiltin(oid) || IsSession(oid)) {
      return object;
    }
    const auto& newest = _newest->Find(oid);
    return newest ? *newest : object;
  }

  Oid OwnerOf(const Object& object) const noexcept {
    return VersionOf(object.header.oid).OwnerOf(object);
  }
  Oid SchemaOf(const Object& object) const noexcept {
    return VersionOf(object.header.oid).SchemaOf(object);
  }
  Oid PlaceOf(const Object& object) const noexcept {
    return VersionOf(object.header.oid).PlaceOf(object);
  }
  Oid TemporarySchema() const noexcept;

  const RoleAccesses& Roles() const noexcept {
    return _common ? *_common : _stored->Roles();
  }
  const RoleAccess* Role(Oid role, Oid place) const noexcept {
    return Roles().Find(role, place);
  }

  template<typename Each>
  void ForEachIn(Oid scope, NameSet set, Each&& each) const {
    VersionOf(scope).ForEachIn(scope, set, each);
  }

  template<typename Each>
  void ForEachReference(Oid referenced, Each&& each) const {
    _stored->ForEachReference(referenced, each);
    _session->ForEachReference(referenced, each);
  }

 private:
  VersionPtr _stored;
  VersionPtr _session;
  VersionPtr _newest;
  std::shared_ptr<const RoleAccesses> _common;
};

}  // namespace sdb::catalog
