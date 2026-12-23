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
#include <iresearch/index/merge/merge_profile.hpp>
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

using irs::pg::kInt4;
using irs::pg::kInt8;
using irs::pg::kOid;
using irs::pg::kText;
using irs::pg::kTimestamptz;

namespace sdb::pg {
namespace {

constexpr SystemSqlColumn kSdbMergesHistoryColumns[] = {
  {"merge_id", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"relation_id", kOid, 0, false, false, 0, 0, SystemKey::None},
  {"origin", kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"outcome", kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"started", kTimestamptz, 0, false, false, 0, 0, SystemKey::None},
  {"finished", kTimestamptz, 0, false, false, 0, 0, SystemKey::None},
  {"total_ms", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"threads", kInt4, 0, false, false, 0, 0, SystemKey::None},
  {"inputs", irs::pg::kInt8Array, kInt8, false, false, 0, 1, SystemKey::None},
  {"input_docs", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"input_live_docs", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"input_bytes", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"estimated_bytes", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"output_docs", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"output_bytes", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"prepare_ms", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"norms_ms", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"columns_ms", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"columns_commit_ms", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"ann_ms", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"postings_ms", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"commit_ms", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"peak_memory_bytes", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"error", kText, 0, false, false, kCCollation, 0, SystemKey::None},
};

constexpr SystemSql kSdbMergesHistorySql{.oid = kSdbMergesHistoryTable,
                                         .schema = "pg_catalog",
                                         .name = "sdb_merges_history",
                                         .relkind = 'r',
                                         .replident = 'n',
                                         .columns = kSdbMergesHistoryColumns};

constexpr SystemIndex kStoreIndexes[] = {
  {kSdbMergesHistorySql["relation_id"], SystemLookup::Object},
};

using search::FinishedMerge;

template<irs::MergeStep Step>
constexpr auto StepMs(const FinishedMerge& row) {
  return row.step_ms[static_cast<size_t>(Step)];
}

class SdbMergesHistory final : public SystemTableScan<kSdbMergesHistorySql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    CatalogSource{kMergeStoreTypes, SystemSchemas::Skip, kStoreIndexes}};

  static constexpr auto kFinished = Shape<kSql, const FinishedMerge>(
    Col<"merge_id">([](const auto& row) { return row.info.merge_id; }),
    Col<"relation_id">([](const auto& row) { return row.info.relation; }),
    Col<"origin">(
      [](const auto& row) { return magic_enum::enum_name(row.info.origin); }),
    Col<"outcome">(
      [](const auto& row) { return magic_enum::enum_name(row.end); }),
    Col<"started">([](const auto& row) { return row.info.started; }),
    Col<"finished">(&FinishedMerge::finished),
    Col<"total_ms">(&FinishedMerge::total_ms),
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
    Col<"output_docs">(&FinishedMerge::output_docs),
    Col<"output_bytes">(&FinishedMerge::output_bytes),
    Col<"prepare_ms">(&StepMs<irs::MergeStep::Prepare>),
    Col<"norms_ms">(&StepMs<irs::MergeStep::Norms>),
    Col<"columns_ms">(&StepMs<irs::MergeStep::Columns>),
    Col<"columns_commit_ms">(&StepMs<irs::MergeStep::ColumnsCommit>),
    Col<"ann_ms">(&StepMs<irs::MergeStep::Ann>),
    Col<"postings_ms">(&StepMs<irs::MergeStep::Postings>),
    Col<"commit_ms">(&StepMs<irs::MergeStep::Commit>),
    Col<"peak_memory_bytes">(&FinishedMerge::peak_memory),
    Col<"error">(
      [](const auto& row) { return NonEmpty(std::string_view{row.error}); }));

  void Row(const duckdb::IndexCatalogEntry& index) { Relation(index.oid); }

  void Row(const duckdb::TableCatalogEntry& table) { Relation(table.oid); }

 private:
  void Relation(duckdb::idx_t relation) {
    if (!Allows<"relation_id">(relation)) {
      return;
    }
    if (!_history) {
      _history = SortedByRelation(search::GetSearchEngine().Registry().History(
        Database().GetAttached().oid));
    }
    for (const auto& row :
         MergesOf(std::span<const FinishedMerge>{*_history}, relation)) {
      Emit<kFinished>(row);
    }
  }

  std::optional<std::vector<FinishedMerge>> _history;
};

}  // namespace

SystemTable gSdbMergesHistory = SystemTableOf<SdbMergesHistory>();

}  // namespace sdb::pg
