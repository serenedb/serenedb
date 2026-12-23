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

#include <cstdint>
#include <iresearch/common/query_location.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/kind.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/privileges.h"
#include "catalog/relation.h"
#include "catalog/role_graph.h"
#include "catalog/search_path.h"
#include "catalog/view.h"

namespace duckdb {

class BoundAtClause;
class ClientContext;

}  // namespace duckdb
namespace sdb::catalog {

struct Acting {
  const RoleAccess* lookups = nullptr;
  const RoleAccess* privileges = nullptr;
  const RoleAccess* current_user = nullptr;
  bool security_definer = false;
};

struct NameScope {
  Oid place = 0;
  SearchPathPtr path;
  Oid user_schema_role = 0;
  bool session_objects = true;
};

struct Asked {
  const duckdb::QualifiedName& name;
  duckdb::QueryLocation location;
  AclMode use = AclMode::NoRights;
  const duckdb::BoundAtClause* at = nullptr;
};

struct ArgumentNames {
  uint32_t count = 0;
  std::span<const std::string> names;
};

class Lookup final {
 public:
  Lookup(duckdb::ClientContext& context, const CatalogView& view,
         NameScope scope, Acting acting);

  const CatalogView& View() const noexcept { return _view; }
  const NameScope& Scope() const noexcept { return _scope; }
  const Acting& ActsAs() const noexcept { return _acting; }

  std::optional<Relation> FindRelation(const Asked& asked);
  Relation GetRelation(const Asked& asked);

  ObjectPtr Find(NameSet set, const Asked& asked);
  ObjectPtr Get(NameSet set, const Asked& asked);

  std::vector<ObjectPtr> FindFunctions(const Asked& asked,
                                       const ArgumentNames& arguments);
  std::vector<ObjectPtr> GetFunctions(const Asked& asked,
                                      const ArgumentNames& arguments);

  ObjectPtr FindSchema(const Asked& asked);
  ObjectPtr GetSchema(const Asked& asked);
  ObjectPtr FindPlace(const Asked& asked);
  ObjectPtr GetPlace(const Asked& asked);

  Oid SchemaToCreateIn(const Asked& asked, bool temporary);

  bool Sees(const Object& object) const;
  std::string NameFor(const Object& object) const;

 private:
  duckdb::ClientContext& _context;
  const CatalogView& _view;
  NameScope _scope;
  Acting _acting;
};

Lookup SessionLookup(duckdb::ClientContext& context);

}  // namespace sdb::catalog
