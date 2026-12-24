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
#include <iresearch/main/client_context.hpp>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/definition.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/progress.h"
#include "catalog/version.h"
#include "catalog/view.h"
#include "pg/catalog/engine/system_table.h"
#include "pg/catalog/utils/session.h"

namespace sdb::pg {

template<typename T>
std::optional<T> NonEmpty(T value) {
  return std::ranges::empty(value) ? std::nullopt
                                   : std::optional<T>{std::move(value)};
}

std::optional<catalog::CatalogView> DirectoryView(
  duckdb::ClientContext& context, catalog::Oid place);

const catalog::Object* FindRole(const catalog::CatalogView& view,
                                std::string_view name);
std::string_view RoleName(const catalog::CatalogView& view, uint64_t role);
duckdb::idx_t TablespaceOf(const catalog::DatabaseDefinition& database);
const catalog::Object* FindOfOtherSession(const Session& session, uint64_t oid);
bool IsOtherTemporarySchema(const Session& session, uint64_t oid);

inline constexpr std::string_view kTemporarySchemaPrefix = "pg_temp_";
const catalog::Object* FindTemporarySchema(const Session& session,
                                           std::string_view name);

bool IsListed(const catalog::Object& object);

const catalog::Object* FindShown(const Session& session, uint64_t oid);
const catalog::Object* FindShown(const Session& session, uint64_t oid,
                                 catalog::Kind kind);
const catalog::Object* FindShownOwner(const Session& session, uint64_t oid);

struct Relation {
  explicit operator bool() const noexcept { return object; }

  const catalog::Object* object = nullptr;
  const catalog::Constraint* key = nullptr;
};

inline std::string_view NameOf(const Relation& relation) {
  return relation.key ? relation.key->name : relation.object->header.name;
}

Relation FindRelation(const Session& session, uint64_t oid);
const catalog::Object* FindTableOfColumn(const Session& session, uint64_t oid);
const catalog::Object* FindViewOfRule(const Session& session, uint64_t oid);

const catalog::ObjectPtr& SystemTableOfRule(catalog::Oid rule);
const SystemTable* SystemTableOf(const catalog::Object& object);
const catalog::Constraint* KeyOfIndex(const catalog::Object& object,
                                      catalog::Oid index);
catalog::Oid RowTypeOf(const catalog::Object& relation);
catalog::Oid TypeOidOf(const catalog::Object& object);
catalog::Oid TypeOidOf(const catalog::Parameter& parameter);
catalog::Oid ArrayTypeOf(const catalog::Object& object);

struct OwnType {
  const catalog::Object* object = nullptr;
  bool array = false;
};

OwnType FindOwnType(const Session& session, uint64_t oid);

std::string ArrayTypeName(const catalog::CatalogVersion& version,
                          const catalog::Object& element);

class ArrayTypeNames final {
 public:
  SystemText Of(const catalog::CatalogVersion& version,
                const catalog::Object& element);

 private:
  const catalog::CatalogVersion* _version = nullptr;
  catalog::Oid _schema = 0;
  bool _unprefixed = false;
};

catalog::ProgressValue ProgressOf(duckdb::ClientContext& context,
                                  const catalog::Object& object);

struct ReplicationOrigin {
  catalog::Oid id = 0;
  std::string name;
  uint64_t remote_lsn = 0;
};

std::vector<ReplicationOrigin> ReplicationOrigins(
  duckdb::ClientContext& context);

}  // namespace sdb::pg
