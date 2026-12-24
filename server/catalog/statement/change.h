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

#include <cstddef>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <memory>
#include <string>
#include <vector>

#include "catalog/definition.h"
#include "catalog/lookup.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/operation.h"
#include "catalog/role_graph.h"
#include "catalog/view.h"

namespace sdb::catalog {

class Change final {
 public:
  explicit Change(duckdb::ClientContext& context)
    : _context{context}, _names{SessionLookup(context)} {}

  Lookup& Names() noexcept { return _names; }
  const Lookup& Names() const noexcept { return _names; }
  const CatalogView& View() const noexcept { return _names.View(); }
  const RoleAccess& Role() const noexcept {
    return *_names.ActsAs().privileges;
  }
  Oid NewOid(bool session) const;

  const ObjectPtr& Find(Oid oid) const;
  CatalogView After() const;

  void PutNamed(ObjectPtr object);
  void Put(ObjectPtr object);
  void Put(const Object& before, Header header);
  void Put(const Object& before, std::shared_ptr<const Definition> definition);
  void Drop(Oid oid);
  void Send(Oid server, std::shared_ptr<const duckdb::SQLStatement> statement,
            std::vector<std::string> target);

  void Notice(std::string message, std::string detail = {});
  void Warn(int code, std::string message);
  void BindUsersAgain(const Object& changed, std::string refusal);

  void Apply() &&;

 private:
  struct Changed {
    ObjectPtr before;
    size_t place = 0;
  };

  void Set(Oid oid, Operation operation);
  void Claim(const Object& relation,
             std::shared_ptr<const TableDefinition> after) const;
  void ClaimLayouts() const;
  void CheckUsers() const;

  duckdb::ClientContext& _context;
  Lookup _names;
  Operations _operations;
  irs::containers::FlatHashMap<Oid, Changed> _changes;
  std::vector<irs::pg::SqlErrorData> _notices;
  std::vector<Oid> _users;
  std::string _refusal;
};

}  // namespace sdb::catalog
