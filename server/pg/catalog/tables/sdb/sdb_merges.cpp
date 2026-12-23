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

#include <cstdint>
#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/main/attached_database.hpp>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>
#include <string_view>
#include <tuple>
#include <vector>

#include "pg/catalog/engine/system_table.h"
#include "pg/catalog/tables/sdb/merge_rows.h"
#include "pg/catalog/tables/tables.h"
#include "search/engine.h"
#include "search/merge_registry.h"
#include "search/task.h"

using irs::pg::kInt4;
using irs::pg::kInt8;
using irs::pg::kOid;
using irs::pg::kText;
using irs::pg::kTimestamptz;

namespace sdb::pg {
namespace {

constexpr SystemSqlColumn kSdbMergesColumns[] = {
  {"merge_id", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"relation_id", kOid, 0, false, false, 0, 0, SystemKey::None},
  {"origin", kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"state", kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"waiting_since", kTimestamptz, 0, false, false, 0, 0, SystemKey::None},
  {"started", kTimestamptz, 0, false, false, 0, 0, SystemKey::None},
  {"elapsed_ms", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"threads", kInt4, 0, false, false, 0, 0, SystemKey::None},
  {"inputs", irs::pg::kInt8Array, kInt8, false, false, 0, 1, SystemKey::None},
  {"input_docs", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"input_live_docs", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"input_bytes", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"estimated_bytes", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"parts_done", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"parts_planned", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"memory_bytes", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"peak_memory_bytes", kInt8, 0, false, false, 0, 0, SystemKey::None},
};

constexpr SystemSql kSdbMergesSql{.oid = kSdbMergesTable,
                                  .schema = "pg_catalog",
                                  .name = "sdb_merges",
                                  .relkind = 'r',
                                  .replident = 'n',
                                  .columns = kSdbMergesColumns};

constexpr SystemIndex kStoreIndexes[] = {
  {kSdbMergesSql["relation_id"], SystemLookup::Object},
};

using search::RunningMergeRow;
using search::WaitingMerge;

class SdbMerges final : public SystemTableScan<kSdbMergesSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    CatalogSource{kMergeStoreTypes, SystemSchemas::Skip, kStoreIndexes}};

  static constexpr auto kRunning = Shape<kSql, const RunningMergeRow>(
    Col<"merge_id">([](const auto& row) { return row.info.merge_id; }),
    Col<"relation_id">([](const auto& row) { return row.info.relation; }),
    Col<"origin">(
      [](const auto& row) { return magic_enum::enum_name(row.info.origin); }),
    Col<"state">([](const auto&) { return std::string_view{"running"}; }),
    Col<"started">([](const auto& row) { return row.info.started; }),
    Col<"elapsed_ms">(&RunningMergeRow::elapsed_ms),
    Col<"threads">([](const auto& row) { return row.info.threads; }),
    Col<"inputs">([](const auto& row) -> const std::vector<uint64_t>& {
      return row.info.inputs;
    }),
    Col<"input_docs">([](const auto& row) { return row.info.input_docs; }),
    Col<"input_live_docs">(
      [](const auto& row) { return row.info.input_live_docs; }),
    Col<"input_bytes">([](const auto& row) { return row.info.input_bytes; }),
    Col<"estimated_bytes">(
      [](const auto& row) { return row.info.estimated_bytes; }),
    Col<"parts_done">([](const auto& row) { return row.status.parts_done; }),
    Col<"parts_planned">(
      [](const auto& row) { return row.status.parts_planned; }),
    Col<"memory_bytes">([](const auto& row) { return row.status.memory; }),
    Col<"peak_memory_bytes">(
      [](const auto& row) { return row.status.peak_memory; }));

  static constexpr auto kWaiting = Shape<kSql, const WaitingMerge>(
    Col<"relation_id">(&WaitingMerge::relation), Col<"origin">([](const auto&) {
      return magic_enum::enum_name(search::MergeOrigin::Background);
    }),
    Col<"state">([](const auto&) { return std::string_view{"waiting"}; }),
    Col<"waiting_since">(&WaitingMerge::since));

  void Row(const duckdb::IndexCatalogEntry& index) { Relation(index.oid); }

  void Row(const duckdb::TableCatalogEntry& table) { Relation(table.oid); }

 private:
  struct Merges {
    std::vector<RunningMergeRow> running;
    std::vector<WaitingMerge> waiting;
  };

  void Relation(duckdb::idx_t relation) {
    if (!Allows<"relation_id">(relation)) {
      return;
    }
    if (!_merges) {
      const auto database = Database().GetAttached().oid;
      _merges.emplace(SortedByRelation(
                        search::GetSearchEngine().Registry().Running(database)),
                      SortedByRelation(search::WaitingMerges(database)));
    }
    for (const auto& row : MergesOf(
           std::span<const RunningMergeRow>{_merges->running}, relation)) {
      Emit<kRunning>(row);
    }
    for (const auto& row :
         MergesOf(std::span<const WaitingMerge>{_merges->waiting}, relation)) {
      Emit<kWaiting>(row);
    }
  }

  std::optional<Merges> _merges;
};

}  // namespace

SystemTable gSdbMerges = SystemTableOf<SdbMerges>();

}  // namespace sdb::pg
