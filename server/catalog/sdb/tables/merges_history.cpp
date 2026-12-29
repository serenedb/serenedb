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
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>
#include <string_view>
#include <tuple>
#include <vector>

#include "iresearch/index/merge/profile.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/sdb/tables/merge_rows.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/table.hpp"
#include "server/storage/engine.hpp"
#include "server/storage/merge_registry.hpp"
#include "server/storage/store.hpp"

namespace sdb::pg {
namespace {

constexpr SystemSqlColumn kSdbMergesHistoryColumns[] = {
  {"merge_id", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"relation_id", irs::pg::kOid, 0, false, false, 0, 0, SystemKey::None},
  {"origin", irs::pg::kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"outcome", irs::pg::kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"started", irs::pg::kTimestamptz, 0, false, false, 0, 0, SystemKey::None},
  {"finished", irs::pg::kTimestamptz, 0, false, false, 0, 0, SystemKey::None},
  {"total_ms", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"threads", irs::pg::kInt4, 0, false, false, 0, 0, SystemKey::None},
  {"inputs", irs::pg::kInt8Array, irs::pg::kInt8, false, false, 0, 1,
   SystemKey::None},
  {"input_docs", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"input_live_docs", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"input_bytes", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"estimated_bytes", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"output_docs", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"output_bytes", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"prepare_ms", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"norms_ms", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"columns_ms", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"columns_commit_ms", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"ann_ms", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"postings_ms", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"commit_ms", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"peak_memory_bytes", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"error", irs::pg::kText, 0, false, false, kCCollation, 0, SystemKey::None},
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
constexpr auto StepMs(const RelationRow<FinishedMerge>& r) {
  return r.row.step_ms[static_cast<size_t>(Step)];
}

class SdbMergesHistory final : public SystemTableScan<kSdbMergesHistorySql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kMergeStoreKinds,
    .indexes = kStoreIndexes,
  }};

  static constexpr auto kFinished =
    Shape<kSql, const RelationRow<FinishedMerge>>(
      Col<"merge_id">([](const auto& r) { return r.row.info.merge_id; }),
      Col<"relation_id">([](const auto& r) { return r.relation; }),
      Col<"origin">(
        [](const auto& r) { return magic_enum::enum_name(r.row.info.origin); }),
      Col<"outcome">(
        [](const auto& r) { return magic_enum::enum_name(r.row.end); }),
      Col<"started">([](const auto& r) { return r.row.info.started; }),
      Col<"finished">([](const auto& r) { return r.row.finished; }),
      Col<"total_ms">([](const auto& r) { return r.row.total_ms; }),
      Col<"threads">([](const auto& r) { return r.row.info.threads; }),
      Col<"inputs">([](const auto& r) -> const std::vector<uint64_t>& {
        return r.row.info.inputs;
      }),
      Col<"input_docs">([](const auto& r) { return r.row.info.input_docs; }),
      Col<"input_live_docs">(
        [](const auto& r) { return r.row.info.input_live_docs; }),
      Col<"input_bytes">([](const auto& r) { return r.row.info.input_bytes; }),
      Col<"estimated_bytes">(
        [](const auto& r) { return r.row.info.estimated_bytes; }),
      Col<"output_docs">([](const auto& r) { return r.row.output_docs; }),
      Col<"output_bytes">([](const auto& r) { return r.row.output_bytes; }),
      Col<"prepare_ms">(&StepMs<irs::MergeStep::Prepare>),
      Col<"norms_ms">(&StepMs<irs::MergeStep::Norms>),
      Col<"columns_ms">(&StepMs<irs::MergeStep::Columns>),
      Col<"columns_commit_ms">(&StepMs<irs::MergeStep::ColumnsCommit>),
      Col<"ann_ms">(&StepMs<irs::MergeStep::Ann>),
      Col<"postings_ms">(&StepMs<irs::MergeStep::Postings>),
      Col<"commit_ms">(&StepMs<irs::MergeStep::Commit>),
      Col<"peak_memory_bytes">([](const auto& r) { return r.row.peak_memory; }),
      Col<"error">(
        [](const auto& r) { return NonEmpty(std::string_view{r.row.error}); }));

  void Row(const catalog::Object& object, const catalog::TableDefinition&) {
    Relation(object);
  }

  void Row(const catalog::Object& object, const catalog::IndexDefinition&) {
    Relation(object);
  }

 private:
  void Relation(const catalog::Object& object) {
    const auto relation = object.header.oid;
    if (!object.running || !Allows<"relation_id">(relation)) {
      return;
    }
    const auto store = object.RunningAs<search::Store>().Serial();
    if (!_history) {
      _history = SortedByStore(search::GetSearchEngine().Registry().History());
    }
    for (const auto& row :
         MergesOf(std::span<const FinishedMerge>{*_history}, store)) {
      Emit<kFinished>({row, relation});
    }
  }

  std::optional<std::vector<FinishedMerge>> _history;
};

}  // namespace

constinit const SystemTable gSdbMergesHistory =
  SystemTableOf<SdbMergesHistory>();

}  // namespace sdb::pg
