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

#include "server/catalog/view.hpp"

#include <utility>
#include <variant>

#include "server/catalog/search_path.hpp"

namespace sdb::catalog {

CatalogView::CatalogView(VersionPtr stored, VersionPtr session,
                         VersionPtr newest)
  : _stored{std::move(stored)},
    _session{std::move(session)},
    _newest{std::move(newest)} {
  if (&_stored->Roles() != &_newest->Roles()) {
    _common = std::make_shared<const RoleAccesses>(
      CommonOf(_stored->Roles(), _newest->Roles()));
  }
}

CatalogView CatalogView::WithSession(VersionPtr session) const {
  auto view = *this;
  view._session = std::move(session);
  return view;
}

CatalogView CatalogView::With(std::span<const Operation> operations) const {
  Operations stored;
  Operations session;
  for (const auto& operation : operations) {
    if (!std::holds_alternative<RemoteChange>(operation)) {
      (IsSession(OidOf(operation)) ? session : stored).push_back(operation);
    }
  }
  auto after = stored.empty() ? _stored : _stored->With(stored);
  auto newest = _newest == _stored ? after : _newest;
  return {
    std::move(after),
    session.empty() ? _session : _session->With(session),
    std::move(newest),
  };
}

Oid CatalogView::TemporarySchema() const noexcept {
  return _session->Find(NameView{0, NameSet::Schemas, kTemporarySchema});
}

}  // namespace sdb::catalog
