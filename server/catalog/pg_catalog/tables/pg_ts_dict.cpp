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

#include "server/catalog/entry/tokenizer.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/lookup.hpp"

namespace sdb::pg {
namespace {

constexpr SystemIndex kTsDictIndexes[] = {
  {kPgTsDictSql["oid"], SystemLookup::Object},
  {kPgTsDictSql["dictname"], SystemLookup::Object},
  {kPgTsDictSql["dictnamespace"], SystemLookup::Namespace},
};

class PgTsDict final : public SystemTableScan<kPgTsDictSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    CatalogSource{kTokenizerTypes, SystemSchemas::Skip, kTsDictIndexes}};

  static constexpr auto kDictionary =
    Shape<kSql, const catalog::TokenizerCatalogEntry>(
      Col<"oid">(&duckdb::CatalogEntry::oid),
      Col<"dictname">(&duckdb::CatalogEntry::name),
      Col<"dictnamespace">(&duckdb::CatalogEntry::ParentSchemaOid),
      Col<"dictowner">(
        [](const auto& dictionary) { return dictionary.permissions.owner; }));

  void Row(const catalog::TokenizerCatalogEntry& tokenizer) {
    Emit<kDictionary>(tokenizer);
  }
};

}  // namespace

SystemTable gPgTsDict = SystemTableOf<PgTsDict>();

}  // namespace sdb::pg
