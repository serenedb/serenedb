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

using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr catalog::Kind kTablespaces[] = {catalog::Kind::Tablespace};

constexpr SystemIndex kTablespaceIndexes[] = {
  {kPgTablespaceSql["oid"], SystemLookup::Object},
  {kPgTablespaceSql["spcname"], SystemLookup::Object},
};

class PgTablespace final : public SystemTableScan<kPgTablespaceSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Instance,
    .kinds = kTablespaces,
    .indexes = kTablespaceIndexes,
    .builtin = true,
  }};

  static constexpr auto kTablespace =
    Shape<kSql, const Object>(Col<"oid">(kOid), Col<"spcname">(kName),
                              Col<"spcowner">(kOwner), Col<"spcacl">(kAcl));

  void Row(const Object& object, const catalog::TablespaceDefinition&) {
    Emit<kTablespace>(object);
  }
};

}  // namespace

constinit const SystemTable gPgTablespace = SystemTableOf<PgTablespace>();

}  // namespace sdb::pg
