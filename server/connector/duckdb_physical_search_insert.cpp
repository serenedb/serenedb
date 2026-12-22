////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "connector/duckdb_physical_search_insert.h"

#include <absl/strings/str_join.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <bitset>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types/batched_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/planner/operator/logical_insert.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/log.hpp>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/entry/search_table.h"
#include "catalog/transaction.h"
#include "connector/column_id.h"
#include "connector/ordered_sink_rows.h"
#include "connector/row_position.h"
#include "connector/search_sink_rows.h"
#include "connector/search_sink_writer.hpp"
#include "search/search_table_changes.h"
#include "search/store.h"
#include "search/table_keys.h"
#include "search/writes.h"

namespace sdb::connector {
namespace {

struct SearchInsertGlobalState : duckdb::GlobalSinkState {
  SearchSinkTable table;
  std::optional<OrderedSinkRows> ordered;
  catalog::SessionTransaction* sdb_txn = nullptr;

  absl::Mutex mutex;
  duckdb::idx_t insert_count = 0;
  std::atomic<duckdb::idx_t> threads{0};
  // RETURNING only: the inserted rows, merged out of the sink threads.
  std::optional<duckdb::BatchedDataCollection> returned;
};

struct SearchUpsertGlobalState final : SearchInsertGlobalState {
  std::unique_ptr<search::ConflictArbiter> arbiter;
};

struct SearchInsertSourceState final : duckdb::GlobalSourceState {
  duckdb::BatchedChunkScanState scan;
};

struct SearchInsertLocalState : duckdb::LocalSinkState {
  SearchSinkRows rows;
  OrderedBatch batch;
  duckdb::idx_t insert_count = 0;
  duckdb::idx_t thread = 0;
  // RETURNING only: collected per sink thread so a parallel insert does not
  // serialise on one collection, and merged on Combine.
  std::optional<duckdb::BatchedDataCollection> returned;
};

struct SearchUpsertLocalState final : SearchInsertLocalState {
  duckdb::SelectionVector kept{STANDARD_VECTOR_SIZE};
  irs::DocRemovalBuilder replaced;
  search::SegmentRows segment_rows;
  search::ConflictArbiter::Scratch conflict;
  std::optional<search::SegmentPatchBuilder> patches;
};

void ReportProgress(duckdb::ExecutionContext& context,
                    const duckdb::DataChunk& chunk) {
  if (const auto& progress = duckdb::ClientConfig::GetConfig(context.client)
                               .sink_progress_callback) {
    progress(chunk.size(), chunk.GetAllocationSize());
  }
}

bool Blocks(duckdb::ExecutionContext& context, SearchInsertGlobalState& gstate,
            SearchInsertLocalState& lstate,
            const duckdb::OperatorSinkInput& input) {
  return gstate.ordered &&
         gstate.ordered->Blocks(context.client, lstate.batch,
                                lstate.partition_info, input.interrupt_state);
}

void StoreRows(duckdb::ExecutionContext& context,
               SearchInsertGlobalState& gstate, SearchInsertLocalState& lstate,
               duckdb::DataChunk& chunk) {
  if (gstate.ordered) {
    gstate.ordered->Append(context.client, lstate.batch, chunk);
  } else {
    lstate.rows.Append(context.client, gstate.table, chunk);
  }
}

void CountRows(const SearchInsertGlobalState& gstate,
               SearchInsertLocalState& lstate, duckdb::DataChunk& chunk) {
  if (lstate.returned) {
    // The chunk is the whole row in table-column order -- the defaults and the
    // STORED generated columns were resolved into the plan below this sink --
    // which is exactly what RETURNING projects over.
    lstate.returned->Append(chunk,
                            gstate.ordered
                              ? lstate.partition_info.batch_index.GetIndex()
                              : lstate.thread);
  }
  lstate.insert_count += chunk.size();
}

void AppendRows(duckdb::ExecutionContext& context,
                SearchInsertGlobalState& gstate, SearchInsertLocalState& lstate,
                duckdb::DataChunk& chunk) {
  StoreRows(context, gstate, lstate, chunk);
  CountRows(gstate, lstate, chunk);
}

void FinishRows(duckdb::ClientContext& context, SearchInsertGlobalState& gstate,
                search::Writes& writes) {
  if (gstate.ordered) {
    gstate.ordered->Finish(context, writes);
  } else {
    FinishSearchSink(context, gstate.table, writes);
  }
}

}  // namespace

InsertOrder PlanInsertOrder(duckdb::ClientContext& context,
                            duckdb::PhysicalOperator& source, bool sorted) {
  if (sorted ||
      !duckdb::Settings::Get<duckdb::PreserveInsertionOrderSetting>(context) ||
      !duckdb::PhysicalPlanGenerator::PreserveInsertionOrder(context, source)) {
    return InsertOrder::Any;
  }
  return duckdb::PhysicalPlanGenerator::UseBatchIndex(context, source)
           ? InsertOrder::Batches
           : InsertOrder::OneThread;
}

SereneDBSearchInsert::SereneDBSearchInsert(
  duckdb::PhysicalPlan& plan, const catalog::SearchTableEntry& table,
  std::vector<std::unique_ptr<duckdb::BoundConstraint>> constraints,
  std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
  bool return_chunk, InsertOrder order)
  : duckdb::PhysicalOperator(plan, duckdb::PhysicalOperatorType::EXTENSION,
                             std::move(types), estimated_cardinality),
    _table(&table),
    _constraints(std::move(constraints)),
    _return_chunk(return_chunk),
    _order(order) {}

SereneDBSearchInsert::SereneDBSearchInsert(
  duckdb::PhysicalPlan& plan,
  std::unique_ptr<duckdb::BoundCreateTableInfo> info,
  duckdb::idx_t estimated_cardinality, InsertOrder order)
  : duckdb::PhysicalOperator(plan, duckdb::PhysicalOperatorType::EXTENSION,
                             {duckdb::LogicalType::BIGINT},
                             estimated_cardinality),
    _order(order),
    _ctas_info(std::move(info)) {}

duckdb::OperatorPartitionInfo SereneDBSearchInsert::RequiredPartitionInfo()
  const {
  return _order == InsertOrder::Batches
           ? duckdb::OperatorPartitionInfo::BatchIndex(DEFAULT_ROW_GROUP_SIZE)
           : duckdb::OperatorPartitionInfo::NoPartitionInfo();
}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchInsert::GetGlobalSinkState(duckdb::ClientContext& context) const {
  auto state = std::make_unique<SearchInsertGlobalState>();
  InitSinkState(context, *state);
  return state;
}

void SereneDBSearchInsert::InitSinkState(
  duckdb::ClientContext& context, duckdb::GlobalSinkState& sink_state) const {
  auto& state = sink_state.Cast<SearchInsertGlobalState>();

  auto table = _table;
  if (_ctas_info) {
    auto& catalog = _ctas_info->schema.ParentCatalog();
    auto entry = catalog.CreateTable(catalog.GetCatalogTransaction(context),
                                     _ctas_info->schema, *_ctas_info);
    table = &entry->Cast<catalog::SearchTableEntry>();
  }

  auto& target = state.table;
  target.store = table->Storage();
  target.catalog = &table->catalog;
  target.table_id = table->oid;
  auto& transaction = catalog::SessionOf(context, table->catalog);
  // Before any sink reads the shard's index config, so a rebuild can tell
  // that this transaction predates a config it publishes.
  transaction.SearchTxn().RegisterWriter(context, target.store, *table);
  table->RequireCurrentSchema();

  const auto& columns = table->GetColumns();
  target.column_ids.reserve(columns.PhysicalColumnCount());
  target.types.reserve(columns.PhysicalColumnCount());
  for (const auto& column : columns.Physical()) {
    target.column_ids.emplace_back(TableColumnId(column));
    target.types.push_back(column.Type());
  }
  target.buffer_bytes = target.store->InlineRowsMax();
  if (_order == InsertOrder::Batches) {
    state.ordered.emplace(context, target);
  }

  state.sdb_txn = &transaction;
  if (_return_chunk) {
    state.returned.emplace(
      context, GetTypes(),
      duckdb::ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
  }
}

void SereneDBSearchInsert::InitLocalState(duckdb::ClientContext& context,
                                          duckdb::LocalSinkState& state) const {
  if (_return_chunk) {
    auto& lstate = state.Cast<SearchInsertLocalState>();
    lstate.thread = sink_state->Cast<SearchInsertGlobalState>()
                      .threads.fetch_add(1, std::memory_order_relaxed);
    lstate.returned.emplace(
      context, GetTypes(),
      duckdb::ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
  }
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchInsert::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate = std::make_unique<SearchInsertLocalState>();
  InitLocalState(context.client, *lstate);
  return lstate;
}

duckdb::SinkResultType SereneDBSearchInsert::Sink(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  auto& gstate = input.global_state.Cast<SearchInsertGlobalState>();
  auto& lstate = input.local_state.Cast<SearchInsertLocalState>();

  if (chunk.size() == 0) {
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  if (Blocks(context, gstate, lstate, input)) {
    return duckdb::SinkResultType::BLOCKED;
  }
  ReportProgress(context, chunk);
  if (_table) {
    duckdb::TableCatalogEntry::VerifyRowConstraints(context.client, *_table,
                                                    _constraints, chunk);
  }
  AppendRows(context, gstate, lstate, chunk);
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkNextBatchType SereneDBSearchInsert::NextBatch(
  duckdb::ExecutionContext&, duckdb::OperatorSinkNextBatchInput& input) const {
  auto& gstate = input.global_state.Cast<SearchInsertGlobalState>();
  auto& lstate = input.local_state.Cast<SearchInsertLocalState>();
  gstate.ordered->NextBatch(lstate.batch, lstate.partition_info);
  return duckdb::SinkNextBatchType::READY;
}

duckdb::SinkNextBatchType SereneDBSearchInsert::UpdateMinBatchIndex(
  duckdb::ExecutionContext&, duckdb::OperatorSinkNextBatchInput& input) const {
  input.global_state.Cast<SearchInsertGlobalState>().ordered->UpdateMinimum(
    input.local_state.partition_info);
  return duckdb::SinkNextBatchType::READY;
}

duckdb::SinkCombineResultType SereneDBSearchInsert::Combine(
  duckdb::ExecutionContext& context,
  duckdb::OperatorSinkCombineInput& input) const {
  auto& gstate = input.global_state.Cast<SearchInsertGlobalState>();
  auto& lstate = input.local_state.Cast<SearchInsertLocalState>();
  if (gstate.ordered) {
    gstate.ordered->Combine(context.client, lstate.batch,
                            lstate.partition_info);
  } else {
    lstate.rows.Combine(context.client, gstate.table,
                        gstate.sdb_txn->SearchTxn());
  }
  absl::MutexLock lock{&gstate.mutex};
  gstate.insert_count += lstate.insert_count;
  if (lstate.returned) {
    gstate.returned->Merge(*lstate.returned);
  }
  return duckdb::SinkCombineResultType::FINISHED;
}

duckdb::SinkFinalizeType SereneDBSearchInsert::Finalize(
  duckdb::Pipeline& pipeline, duckdb::Event& event,
  duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  if (_ctas_info) {
    SDB_IF_FAILURE("crash_before_commit") { SDB_IMMEDIATE_ABORT(); }
  }
  auto& gstate = input.global_state.Cast<SearchInsertGlobalState>();
  auto& search_txn = gstate.sdb_txn->SearchTxn();
  FinishRows(context, gstate, search_txn);
  search_txn.CheckKeys(context, *gstate.table.store, _conflict);
  return duckdb::SinkFinalizeType::READY;
}

std::unique_ptr<duckdb::GlobalSourceState>
SereneDBSearchInsert::GetGlobalSourceState(
  duckdb::ClientContext& context) const {
  auto state = std::make_unique<SearchInsertSourceState>();
  if (_return_chunk) {
    sink_state->Cast<SearchInsertGlobalState>().returned->InitializeScan(
      state->scan);
  }
  return state;
}

duckdb::SourceResultType SereneDBSearchInsert::GetDataInternal(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSourceInput& input) const {
  auto& source = input.global_state.Cast<SearchInsertSourceState>();
  auto& gstate = sink_state->Cast<SearchInsertGlobalState>();
  if (gstate.returned) {
    gstate.returned->Scan(source.scan, chunk);
    return chunk.size() == 0 ? duckdb::SourceResultType::FINISHED
                             : duckdb::SourceResultType::HAVE_MORE_OUTPUT;
  }

  chunk.SetCardinalityUnsafe(1);
  chunk.data[0].SetValue(0, duckdb::Value::BIGINT(gstate.insert_count));
  return duckdb::SourceResultType::FINISHED;
}

SereneDBSearchUpsert::SereneDBSearchUpsert(
  duckdb::PhysicalPlan& plan, const catalog::SearchTableEntry& table,
  std::vector<std::unique_ptr<duckdb::BoundConstraint>> constraints,
  std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
  bool return_chunk, InsertOrder order, bool replace, bool in_place,
  std::vector<ColumnId> target, std::vector<ReplacedColumn> patched,
  std::vector<duckdb::PhysicalIndex> assigned)
  : SereneDBSearchInsert(plan, table, std::move(constraints), std::move(types),
                         estimated_cardinality, return_chunk, order),
    _replace(replace),
    _in_place(in_place),
    _target(std::move(target)),
    _patched(std::move(patched)),
    _assigned(std::move(assigned)) {
  _conflict = search::KeyConflict::Upsert;
}

duckdb::InsertionOrderPreservingMap<std::string>
SereneDBSearchUpsert::ParamsToString() const {
  duckdb::InsertionOrderPreservingMap<std::string> result;
  result["On Conflict"] = _replace ? "REPLACE" : "DO NOTHING";
  if (!_patched.empty()) {
    std::vector<std::string_view> names;
    names.reserve(_patched.size());
    for (const auto& column : _patched) {
      names.push_back(_table->GetColumns()
                        .GetColumn(duckdb::PhysicalIndex{column.input})
                        .Name()
                        .GetIdentifierName());
    }
    result["Patched Columns"] = absl::StrJoin(names, ", ");
  }
  return result;
}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchUpsert::GetGlobalSinkState(duckdb::ClientContext& context) const {
  auto state = std::make_unique<SearchUpsertGlobalState>();
  InitSinkState(context, *state);
  state->arbiter = state->sdb_txn->SearchTxn().ArbitrateConflicts(
    context, state->table.store,
    search::ConflictArbiters(*_table, _target,
                             _table->catalog.GetCatalogTransaction(context)));
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchUpsert::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate = std::make_unique<SearchUpsertLocalState>();
  InitLocalState(context.client, *lstate);
  return lstate;
}

duckdb::SinkResultType SereneDBSearchUpsert::Sink(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  auto& gstate = input.global_state.Cast<SearchUpsertGlobalState>();
  auto& lstate = input.local_state.Cast<SearchUpsertLocalState>();
  if (Blocks(context, gstate, lstate, input)) {
    return duckdb::SinkResultType::BLOCKED;
  }
  ReportProgress(context, chunk);
  duckdb::TableCatalogEntry::VerifyRowConstraints(
    context.client, *_table, _constraints, chunk,
    _replace ? &_assigned : nullptr);
  const auto& column_ids = gstate.table.column_ids;
  if (!_replace) {
    const auto kept =
      gstate.arbiter->Admit(chunk, column_ids, lstate.kept, lstate.conflict);
    if (kept == 0) {
      return duckdb::SinkResultType::NEED_MORE_INPUT;
    }
    if (kept != chunk.size()) {
      chunk.Slice(lstate.kept, kept);
    }
    AppendRows(context, gstate, lstate, chunk);
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  if (!_in_place) {
    gstate.arbiter->Replace(
      chunk, column_ids,
      [&](duckdb::idx_t, const search::KeyHolder& holder) {
        lstate.replaced.Add(static_cast<uint32_t>(holder.segment), holder.doc);
      },
      lstate.conflict);
    AppendRows(context, gstate, lstate, chunk);
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  auto& order = lstate.segment_rows.order;
  order.clear();
  gstate.arbiter->Replace(
    chunk, column_ids,
    [&](duckdb::idx_t row, const search::KeyHolder& holder) {
      order.emplace_back(
        MakeRowPosition(static_cast<uint32_t>(holder.segment), holder.doc),
        static_cast<duckdb::sel_t>(row));
    },
    lstate.conflict);
  if (order.empty()) {
    AppendRows(context, gstate, lstate, chunk);
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  CountRows(gstate, lstate, chunk);
  std::bitset<STANDARD_VECTOR_SIZE> patched_rows;
  for (const auto& [position, row] : order) {
    patched_rows.set(row);
  }
  search::PatchSegmentRows(lstate.patches, _patched,
                           gstate.sdb_txn->SearchTxn()
                             .PinnedVersion(context.client, *gstate.table.store)
                             .Segments(),
                           lstate.segment_rows, chunk);
  duckdb::idx_t inserted = 0;
  for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
    if (!patched_rows[row]) {
      lstate.kept.set_index(inserted++, row);
    }
  }
  if (inserted != 0) {
    chunk.Slice(lstate.kept, inserted);
    StoreRows(context, gstate, lstate, chunk);
  }
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType SereneDBSearchUpsert::Combine(
  duckdb::ExecutionContext& context,
  duckdb::OperatorSinkCombineInput& input) const {
  auto& lstate = input.local_state.Cast<SearchUpsertLocalState>();
  auto& gstate = input.global_state.Cast<SearchUpsertGlobalState>();
  auto& search_txn = gstate.sdb_txn->SearchTxn();
  if (!lstate.replaced.Empty()) {
    search_txn.AddRemoval(context.client, gstate.table.store,
                          std::move(lstate.replaced));
  }
  if (lstate.patches && !lstate.patches->Empty()) {
    search_txn.AddPatches(gstate.table.store,
                          std::move(*lstate.patches).Finish());
  }
  return SereneDBSearchInsert::Combine(context, input);
}

duckdb::SinkFinalizeType SereneDBSearchUpsert::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  auto& gstate = input.global_state.Cast<SearchUpsertGlobalState>();
  auto& search_txn = gstate.sdb_txn->SearchTxn();
  FinishRows(context, gstate, search_txn);
  if (_in_place) {
    search_txn.CheckConflicts(*gstate.table.store);
  }
  search_txn.CheckKeys(context, *gstate.table.store, _conflict,
                       gstate.arbiter.get());
  return duckdb::SinkFinalizeType::READY;
}

}  // namespace sdb::connector
