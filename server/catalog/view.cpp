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

#include "catalog/view.h"

#include <variant>

#include "catalog/search_path.h"

namespace sdb::catalog {

CatalogView CatalogView::With(std::span<const Operation> operations) const {
  Operations stored;
  Operations session;
  for (const auto& operation : operations) {
    const auto* put = std::get_if<Put>(&operation);
    const auto* drop = std::get_if<Drop>(&operation);
    if (put || drop) {
      const auto oid = put ? put->object->header.oid : drop->oid;
      (IsSession(oid) ? session : stored).push_back(operation);
    }
  }
  return {
    stored.empty() ? _stored : _stored->With(stored),
    session.empty() ? _session : _session->With(session),
    _newest,
  };
}

const ObjectPtr& CatalogView::FindByPart(Oid part) const noexcept {
  const auto& version = VersionOf(part);
  return version.Find(version.ObjectOfPart(part));
}

const ObjectPtr& CatalogView::Holding(Oid oid) const noexcept {
  const auto& object = Find(oid);
  return object ? object : FindByPart(oid);
}

Oid CatalogView::OwnerOf(const Object& object) const noexcept {
  return VersionOf(object.header.oid).OwnerOf(object);
}

Oid CatalogView::SchemaOf(const Object& object) const noexcept {
  return VersionOf(object.header.oid).SchemaOf(object);
}

Oid CatalogView::PlaceOf(const Object& object) const noexcept {
  return VersionOf(object.header.oid).PlaceOf(object);
}

Oid CatalogView::TemporarySchema() const noexcept {
  return _session->Find(NameView{0, NameSet::Schemas, kTemporarySchema});
}

}  // namespace sdb::catalog
