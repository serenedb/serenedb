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

#include <string_view>

#include "pg/catalog/tables/tables.h"

using sdb::catalog::DatabaseDefinition;
using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr SystemIndex kDatabaseIndexes[] = {
  {kPgDatabaseSql["oid"], SystemLookup::Object},
  {kPgDatabaseSql["datname"], SystemLookup::Object},
};

constexpr auto kLocale = [](const auto&) {
  return std::string_view{"C.UTF-8"};
};

template<auto Field>
constexpr auto kField = [](const Object& database) {
  return database.As<DatabaseDefinition>().*Field;
};

class PgDatabase final : public SystemTableScan<kPgDatabaseSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Instance,
    .kinds = kDatabases,
    .indexes = kDatabaseIndexes,
  }};

  static constexpr auto kDatabase = Shape<kSql, const Object>(
    Col<"oid">(kOid), Col<"datname">(kName), Col<"datdba">(kOwner),
    Col<"encoding">(kAlways<kUtf8Encoding>), Col<"datlocprovider">(kAlways<'c'>),
    Col<"datallowconn">(kField<&DatabaseDefinition::allow_connections>),
    Col<"datconnlimit">(kField<&DatabaseDefinition::connection_limit>),
    Col<"dattablespace">([](const auto& database) -> duckdb::idx_t {
      const auto tablespace =
        database.template As<DatabaseDefinition>().tablespace;
      return tablespace != 0 ? tablespace : kPgDefaultTablespace;
    }),
    Col<"datcollate">(kLocale), Col<"datctype">(kLocale), Col<"datacl">(kAcl));

  void Row(const Object& object, const DatabaseDefinition&) {
    Emit<kDatabase>(object);
  }
};

}  // namespace

constinit const SystemTable gPgDatabase = SystemTableOf<PgDatabase>();

}  // namespace sdb::pg
