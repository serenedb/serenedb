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

#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/comments.hpp"

using sdb::catalog::Kind;
using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr Kind kTablespaces[] = {Kind::Tablespace};
constexpr Kind kShared[] = {Kind::Database, Kind::Role, Kind::Tablespace};

constexpr SystemKinds kClasses[] = {
  {kPgDatabaseTable, kDatabases},
  {kPgAuthidTable, kRoles},
  {kPgTablespaceTable, kTablespaces},
};

constexpr SystemIndex kIndexes[] = {
  {kPgShdescriptionSql["objoid"], SystemLookup::Object},
  {kPgShdescriptionSql["classoid"], SystemLookup::Kind, kClasses},
};

class PgShdescription final : public SystemTableScan<kPgShdescriptionSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Instance,
    .kinds = kShared,
    .indexes = kIndexes,
  }};

  static constexpr auto kDescription = Shape<kSql, const Object>(
    Col<"objoid">(kOid), Col<"classoid">([](const auto& object) {
      return ClassOf(object.header.kind);
    }),
    Col<"description">([](const auto& object) {
      return SystemStableText{object.header.comment};
    }));

  template<typename D>
  void Row(const Object& object, const D&) {
    if (!object.header.comment.empty()) {
      Emit<kDescription>(object);
    }
  }
};

}  // namespace

constinit const SystemTable gPgShdescription = SystemTableOf<PgShdescription>();

}  // namespace sdb::pg
