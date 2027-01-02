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

#include <absl/container/inlined_vector.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/scope.hpp"
#include "server/catalog/view.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/reference.hpp"

namespace duckdb {

class BoundAtClause;
class ClientContext;

}  // namespace duckdb
namespace sdb {

class ConnectionContext;

}  // namespace sdb
namespace sdb::catalog {

inline constexpr std::string_view kAttachmentHint =
  "An attached database belongs to the session that attached it. CREATE SERVER "
  "makes one that all sessions see.";

struct Acting {
  const RoleAccess* lookups = nullptr;
  const RoleAccess* privileges = nullptr;
  const RoleAccess* current_user = nullptr;
  bool security_definer = false;
};

struct Asked {
  const duckdb::QualifiedName& name;
  duckdb::QueryLocation location;
  AclMode use = AclMode::NoRights;
  const duckdb::BoundAtClause* at = nullptr;
  bool any_case = false;
};

struct ArgumentNames {
  static constexpr uint32_t kUnknown = std::numeric_limits<uint32_t>::max();

  uint32_t count = kUnknown;
  std::span<const std::string_view> names;
  const std::vector<duckdb::LogicalType>* types = nullptr;
};

using ArgumentPlaces = absl::InlinedVector<uint32_t, 8>;
inline constexpr auto kOmittedArgument = std::numeric_limits<uint32_t>::max();

std::optional<ArgumentPlaces> PlacesOf(const FunctionDefinition& function,
                                       const ArgumentNames& arguments);

struct CreateTarget {
  Oid schema = 0;
  bool temporary = false;
  const Object* server = nullptr;
  std::string remote_schema;
};

using Functions = absl::InlinedVector<const Object*, 4>;

struct SchemaPlace {
  const CatalogVersion* version = nullptr;
  const Object* schema = nullptr;
  const Object* server = nullptr;
  const std::shared_ptr<const InstanceDirectory>* directory = nullptr;
  std::string_view name;
  Oid place = 0;

  bool IsRemote() const noexcept { return !version; }
};

using PathSchemas = absl::InlinedVector<std::optional<SchemaPlace>, 3>;

struct WayToSchema {
  struct Before {
    const CatalogVersion* version = nullptr;
    Oid schema = 0;
  };

  Oid schema = 0;
  NameSet set = NameSet::Relations;
  bool leads = false;
  absl::InlinedVector<Before, 3> before;
};

struct SchemaOnPath {
  Oid place = 0;
  std::string name;
};

class Lookup final {
 public:
  Lookup(duckdb::ClientContext& context, const CatalogView& view,
         NameScope scope, Acting acting);

  ConnectionContext& Context() const noexcept { return _context; }
  const CatalogView& View() const noexcept { return _view; }
  const NameScope& Scope() const noexcept { return _scope; }
  void DivideIntegers(bool divides) noexcept {
    _scope.integer_division = divides;
  }
  const Acting& ActsAs() const noexcept { return _acting; }

  std::optional<Relation> FindRelation(const Asked& asked) const;
  Relation GetRelation(const Asked& asked) const;
  Relation GetRelation(const duckdb::Reference& reference,
                       const duckdb::SeenRelation& seen,
                       duckdb::QueryLocation location,
                       const duckdb::BoundAtClause* at) const;

  const Object* Find(NameSet set, const Asked& asked) const;
  const Object& Get(NameSet set, const Asked& asked) const;

  NamedType FindType(const Asked& asked) const;
  NamedType GetType(const Asked& asked) const;

  Functions FindFunctions(const Asked& asked,
                          const ArgumentNames& arguments) const;
  Functions GetFunctions(const Asked& asked,
                         const ArgumentNames& arguments) const;

  std::vector<const Constraint*> GetConstraints(const Asked& asked) const;

  std::vector<SchemaOnPath> SchemasOnPath(bool implicit) const;

  CreateTarget WhereToCreate(const Asked& asked, bool temporary) const;

  bool Sees(const Object& object) const;
  bool SeesPlaceOf(const Object& object) const;
  bool LeadsTo(Oid schema, NameSet set, std::string_view key) const;
  bool LeadsTo(const Object& object, Oid part = 0) const;
  std::string NameFor(const Object& object) const;
  std::string NameFor(Oid schema, NameSet set, std::string_view name) const;

 private:
  ConnectionContext& _context;
  const CatalogView& _view;
  NameScope _scope;
  Acting _acting;
  mutable Observer _observer;
  mutable PathSchemas _on_path;
  mutable WayToSchema _way;
};

Lookup SessionLookup(duckdb::ClientContext& context);
Lookup RunLookup(duckdb::ClientContext& context, const RunScope* scope);
const RoleAccess& RunRole(const duckdb::ClientContext& context,
                          const RunScope* scope);

}  // namespace sdb::catalog
