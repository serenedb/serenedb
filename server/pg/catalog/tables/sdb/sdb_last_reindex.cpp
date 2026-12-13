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

#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <string_view>

#include "catalog/entry/inverted_index.h"
#include "pg/catalog/engine/system_table.h"
#include "pg/catalog/tables/tables.h"
#include "search/store.h"

namespace sdb::pg {
namespace {

constexpr SystemSqlColumn kSdbLastReindexColumns[] = {
  {"index_id", kOid, 0, false, false, 0, 0, SystemKey::None},
  {"action", kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"files_added", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"files_changed", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"files_removed", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"files_rescanned", kInt8, 0, false, false, 0, 0, SystemKey::None},
};

constexpr SystemSql kSdbLastReindexSql{.oid = kSdbLastReindexTable,
                                       .schema = "pg_catalog",
                                       .name = "sdb_last_reindex",
                                       .relkind = 'r',
                                       .replident = 'n',
                                       .columns = kSdbLastReindexColumns};

constexpr duckdb::CatalogType kIndexTypes[] = {
  duckdb::CatalogType::INDEX_ENTRY};

constexpr SystemIndex kIndexIndexes[] = {
  {kSdbLastReindexSql["index_id"], SystemLookup::Object},
};

struct Pass {
  duckdb::idx_t index;
  search::StoreLayout::ReindexPass pass;
};

class SdbLastReindex final : public SystemTableScan<kSdbLastReindexSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    CatalogSource{kIndexTypes, SystemSchemas::Skip, kIndexIndexes}};

  static constexpr auto kPass = Shape<kSql, const Pass>(
    Col<"index_id">(&Pass::index), Col<"action">([](const auto& row) {
      return std::string_view{row.pass.action};
    }),
    Col<"files_added">([](const auto& row) { return row.pass.files_added; }),
    Col<"files_changed">(
      [](const auto& row) { return row.pass.files_changed; }),
    Col<"files_removed">(
      [](const auto& row) { return row.pass.files_removed; }),
    Col<"files_rescanned">(
      [](const auto& row) { return row.pass.files_rescanned; }));

  void Row(const duckdb::IndexCatalogEntry& index) {
    if (!Allows<"index_id">(index.oid) || !catalog::IsInvertedIndex(index)) {
      return;
    }
    const auto& storage = index.Cast<catalog::InvertedIndexEntry>().Storage();
    if (!storage) {
      return;
    }
    if (auto pass = storage->LastReindexPass()) {
      Emit<kPass>({index.oid, std::move(*pass)});
    }
  }
};

}  // namespace

SystemTable gSdbLastReindex = SystemTableOf<SdbLastReindex>();

}  // namespace sdb::pg
