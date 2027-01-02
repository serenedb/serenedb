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

#include <absl/functional/function_ref.h>

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/operation.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/view.hpp"

namespace sdb::catalog {

enum class TypeChange : uint8_t {
  Fields,
  FieldTypes,
  Labels,
  Positions,
};

struct TypeUsers {
  std::vector<Oid> tables;
  std::vector<Oid> indexes;
};

class Change final {
 public:
  explicit Change(duckdb::ClientContext& context,
                  const RunScope* scope = nullptr)
    : _context{context}, _names{RunLookup(context, scope)} {}

  duckdb::ClientContext& Context() const noexcept { return _context; }
  Lookup& Names() noexcept { return _names; }
  const Lookup& Names() const noexcept { return _names; }
  const CatalogView& View() const noexcept { return _names.View(); }
  const RoleAccess& Role() const noexcept {
    return *_names.ActsAs().privileges;
  }
  Oid NewOid(bool session) const;

  const Object* Find(Oid oid) const;
  const Object& Get(Oid oid) const;
  const CatalogView& After() const;
  template<typename Each>
  void ForEachChanged(Kind kind, Each&& each) const {
    for (const auto& [_, changed] : _changes) {
      const auto* put = std::get_if<catalog::Put>(&_operations[changed.place]);
      const auto* after = put ? put->object.get() : nullptr;
      const auto* object = after ? after : changed.before;
      if (object && object->header.kind == kind) {
        each(changed.before, after);
      }
    }
  }

  const Object& PutNamed(Object object);
  void Begin(Object object);
  const Object& Put(Object object);
  const Object& Put(const Object& before, Header header);
  const Object& Put(const Object& before,
                    std::shared_ptr<const Definition> definition);
  TypeUsers PutLabels(const Object& before,
                      std::shared_ptr<const Definition> definition,
                      TypeChange change);
  void Relabel(const RenamedLabel& renamed);
  void Drop(Oid oid);
  void ReplaceRows(Oid table) { _emptied.push_back(table); }
  void Send(RemoteChange change) {
    _operations.emplace_back(std::move(change));
  }

  void Notice(std::string_view message, std::string_view detail = {},
              std::string_view hint = {});
  void Warn(int code, std::string_view message) {
    _notices.push_back(SQL_ERROR_DATA(ERR_CODE(code), ERR_MSG(message)));
  }
  void ForgetNotices() noexcept { _notices.clear(); }
  void BindUsersAgain(const Object& changed, std::string refusal);

  void Apply() &&;

 private:
  struct Changed {
    const Object* before = nullptr;
    size_t place = 0;
  };

  void Set(Oid oid, Operation operation);
  const Object& Add(Object object);
  void AddUser(Oid user);
  void Follow(const Object& before, const Object& after);
  TypeUsers FollowType(const Object& after, TypeChange change);
  void Claim(const Object& relation,
             std::shared_ptr<const TableDefinition> after) const;
  void ClaimLayouts() const;
  void Write();
  void FollowUsers();

  duckdb::ClientContext& _context;
  Lookup _names;
  std::vector<ObjectPtr> _objects;
  Operations _operations;
  irs::containers::FlatHashMap<Oid, Changed> _changes;
  mutable std::optional<CatalogView> _after;
  mutable Operations _unseen;
  std::vector<Oid> _emptied;
  std::vector<irs::pg::SqlErrorData> _notices;
  std::vector<Oid> _users;
  std::string _refusal;
};

void BindUser(const Lookup& names, const Object& user, std::string_view refusal,
              absl::FunctionRef<void()> bind);
[[noreturn]] void ThrowMemberOfItself(const Lookup& names,
                                      const Object& object);

}  // namespace sdb::catalog
