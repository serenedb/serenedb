////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <cstdint>
#include <optional>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/view.hpp"
#include "server/function/function.hpp"

namespace sdb::pg {

struct OtherSession {
  uint64_t number = 0;
  catalog::VersionPtr objects;
};

struct Session {
  Session(duckdb::ClientContext& context, const catalog::RunScope* scope)
    : context{&context},
      scope{scope},
      lookup{catalog::RunLookup(context, scope)},
      observer{lookup.View(), *lookup.ActsAs().lookups} {}

  const catalog::CatalogView& View() const noexcept { return lookup.View(); }
  const catalog::RoleAccess& Role() const noexcept {
    return *lookup.ActsAs().lookups;
  }
  bool Sees(const catalog::Object& object) const {
    return observer.Sees(object) && lookup.SeesPlaceOf(object);
  }

  duckdb::ClientContext* context;
  const catalog::RunScope* scope;
  catalog::Lookup lookup;
  mutable catalog::Observer observer;
  mutable std::optional<std::vector<OtherSession>> other_sessions;
};

inline Session MakeSession(duckdb::ClientContext* context,
                           const catalog::RunScope* scope = nullptr) {
  return Session{*context, scope};
}

struct SessionState final : duckdb::FunctionLocalState {
  SessionState(duckdb::ClientContext& context, const catalog::RunScope* scope)
    : session{context, scope} {}

  Session session;
};

}  // namespace sdb::pg
