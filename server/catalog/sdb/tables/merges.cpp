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

#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/sdb/tables/merge_rows.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/table.hpp"
#include "server/storage/engine.hpp"
#include "server/storage/maintenance/loop.hpp"
#include "server/storage/merge_registry.hpp"
#include "server/storage/store.hpp"

namespace sdb::pg {
namespace {

constexpr SystemSqlColumn kSdbMergesColumns[] = {
  {"merge_id", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"relation_id", irs::pg::kOid, 0, false, false, 0, 0, SystemKey::None},
  {"origin", irs::pg::kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"state", irs::pg::kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"waiting_since", irs::pg::kTimestamptz, 0, false, false, 0, 0,
   SystemKey::None},
  {"started", irs::pg::kTimestamptz, 0, false, false, 0, 0, SystemKey::None},
  {"elapsed_ms", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"threads", irs::pg::kInt4, 0, false, false, 0, 0, SystemKey::None},
  {"inputs", irs::pg::kInt8Array, irs::pg::kInt8, false, false, 0, 1,
   SystemKey::None},
  {"input_docs", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"input_live_docs", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"input_bytes", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"estimated_bytes", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"parts_done", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"parts_planned", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"memory_bytes", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"peak_memory_bytes", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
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

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kMergeStoreKinds,
    .indexes = kStoreIndexes,
  }};

  static constexpr auto kRunning =
    Shape<kSql, const RelationRow<RunningMergeRow>>(
      Col<"merge_id">([](const auto& r) { return r.row.info.merge_id; }),
      Col<"relation_id">([](const auto& r) { return r.relation; }),
      Col<"origin">(
        [](const auto& r) { return magic_enum::enum_name(r.row.info.origin); }),
      Col<"state">([](const auto&) { return std::string_view{"running"}; }),
      Col<"started">([](const auto& r) { return r.row.info.started; }),
      Col<"elapsed_ms">([](const auto& r) { return r.row.elapsed_ms; }),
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
      Col<"parts_done">([](const auto& r) { return r.row.status.parts_done; }),
      Col<"parts_planned">(
        [](const auto& r) { return r.row.status.parts_planned; }),
      Col<"memory_bytes">([](const auto& r) { return r.row.status.memory; }),
      Col<"peak_memory_bytes">(
        [](const auto& r) { return r.row.status.peak_memory; }));

  static constexpr auto kWaiting = Shape<kSql, const RelationRow<WaitingMerge>>(
    Col<"relation_id">([](const auto& r) { return r.relation; }),
    Col<"origin">([](const auto&) {
      return magic_enum::enum_name(search::MergeOrigin::Background);
    }),
    Col<"state">([](const auto&) { return std::string_view{"waiting"}; }),
    Col<"waiting_since">([](const auto& r) { return r.row.since; }));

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
    if (!_merges) {
      _merges.emplace(
        SortedByStore(search::GetSearchEngine().Registry().Running()),
        SortedByStore(search::WaitingMerges()));
    }
    for (const auto& row :
         MergesOf(std::span<const RunningMergeRow>{_merges->running}, store)) {
      Emit<kRunning>({row, relation});
    }
    for (const auto& row :
         MergesOf(std::span<const WaitingMerge>{_merges->waiting}, store)) {
      Emit<kWaiting>({row, relation});
    }
  }

  struct Merges {
    std::vector<RunningMergeRow> running;
    std::vector<WaitingMerge> waiting;
  };

  std::optional<Merges> _merges;
};

}  // namespace

constinit const SystemTable gSdbMerges = SystemTableOf<SdbMerges>();

}  // namespace sdb::pg
