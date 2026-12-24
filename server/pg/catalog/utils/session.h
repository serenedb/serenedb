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

#include <array>
#include <cstdint>
#include <deque>
#include <iresearch/function/function.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/lookup.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/rights.h"
#include "catalog/role_graph.h"
#include "catalog/view.h"

namespace sdb::pg {

struct RegOutRecent {
  uint64_t key = 0;
  std::string_view text;
};

inline constexpr size_t kRegOutLimit = 4096;

class TablesOfColumns final {
 public:
  const catalog::Object* Find(const catalog::CatalogView& view,
                              uint64_t column);

 private:
  std::optional<irs::containers::FlatHashMap<uint64_t, const catalog::Object*>>
    _tables;
};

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
    return observer.Sees(object);
  }

  duckdb::ClientContext* context;
  const catalog::RunScope* scope;
  catalog::Lookup lookup;
  mutable catalog::Observer observer;
  mutable irs::containers::FlatHashMap<std::pair<uint8_t, uint64_t>,
                                       std::string_view>
    reg_out;
  mutable std::deque<std::string> reg_out_texts;
  mutable std::array<RegOutRecent, 64> reg_out_recent;
  mutable TablesOfColumns tables_of_columns;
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
