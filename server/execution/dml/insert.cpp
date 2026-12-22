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

#include "server/execution/dml/insert.hpp"

#include <absl/strings/str_join.h>
#include <absl/synchronization/mutex.h>

#include <bitset>
#include "server/catalog/catalog.hpp"
#include "server/catalog/entry/schema.hpp"
#include "server/catalog/entry/table.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/database/config.hpp"
#include "server/parser/parsed_data/drop_info.hpp"
#include "server/planner/operator/insert.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/log/log.hpp"
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "server/catalog/store/catalog.hpp"
#include "server/catalog/entry/search_table.hpp"
#include "server/catalog/store/transaction.hpp"
#include "server/catalog/column_id.hpp"
#include "server/storage/row_position.hpp"
#include "server/execution/index/sink_rows.hpp"
#include "server/execution/index/sink_writer.hpp"
#include "server/storage/table_changes.hpp"
#include "server/storage/store.hpp"
#include "server/storage/table_keys.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {
namespace {

struct SearchInsertGlobalState : duckdb::GlobalSinkState {
  SearchSinkTable table;
  catalog::SessionTransaction* sdb_txn = nullptr;

  absl::Mutex mutex;
  duckdb::idx_t insert_count = 0;
  // RETURNING only: the inserted rows, merged out of the sink threads.
  std::optional<duckdb::ColumnDataCollection> returned;
};

struct SearchUpsertGlobalState final : SearchInsertGlobalState {
  std::unique_ptr<search::ConflictArbiter> arbiter;
};

struct SearchInsertSourceState final : duckdb::GlobalSourceState {
  duckdb::ColumnDataScanState scan;
};

struct SearchInsertLocalState : duckdb::LocalSinkState {
  SearchSinkRows rows;
  duckdb::idx_t insert_count = 0;
  // RETURNING only: collected per sink thread so a parallel insert does not
  // serialise on one collection, and merged on Combine.
  std::optional<duckdb::ColumnDataCollection> returned;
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

void AppendRows(duckdb::ExecutionContext& context,
                SearchInsertGlobalState& gstate, SearchInsertLocalState& lstate,
                duckdb::DataChunk& chunk) {
  lstate.rows.Append(context.client, gstate.table, chunk);
  if (lstate.returned) {
    // The chunk is the whole row in table-column order -- the defaults and the
    // STORED generated columns were resolved into the plan below this sink --
    // which is exactly what RETURNING projects over.
    lstate.returned->Append(chunk);
  }
  lstate.insert_count += chunk.size();
}

}  // namespace

SereneDBSearchInsert::SereneDBSearchInsert(
  duckdb::PhysicalPlan& plan, const catalog::SearchTableEntry& table,
  std::vector<std::unique_ptr<duckdb::BoundConstraint>> constraints,
  std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
  bool return_chunk)
  : duckdb::PhysicalOperator(plan, duckdb::PhysicalOperatorType::EXTENSION,
                             std::move(types), estimated_cardinality),
    _table(&table),
    _constraints(std::move(constraints)),
    _return_chunk(return_chunk) {}

SereneDBSearchInsert::SereneDBSearchInsert(
  duckdb::PhysicalPlan& plan,
  std::unique_ptr<duckdb::BoundCreateTableInfo> info,
  duckdb::idx_t estimated_cardinality)
  : duckdb::PhysicalOperator(plan, duckdb::PhysicalOperatorType::EXTENSION,
                             {duckdb::LogicalType::BIGINT},
                             estimated_cardinality),
    _ctas_info(std::move(info)) {}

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
  transaction.SearchTxn().RegisterWriter(target.store, *table);
  table->RequireCurrentSchema();

  const auto& columns = table->GetColumns();
  target.column_ids.reserve(columns.PhysicalColumnCount());
  target.types.reserve(columns.PhysicalColumnCount());
  for (const auto& column : columns.Physical()) {
    target.column_ids.emplace_back(TableColumnId(column));
    target.types.push_back(column.Type());
  }
  target.buffer_bytes = target.store->InlineRowsMax();

  state.sdb_txn = &transaction;
  if (_return_chunk) {
    state.returned.emplace(context, GetTypes());
  }
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchInsert::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate = std::make_unique<SearchInsertLocalState>();
  if (_return_chunk) {
    lstate->returned.emplace(context.client, GetTypes());
  }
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
  ReportProgress(context, chunk);
  if (_table) {
    duckdb::TableCatalogEntry::VerifyRowConstraints(context.client, *_table,
                                                    _constraints, chunk);
  }
  AppendRows(context, gstate, lstate, chunk);
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType SereneDBSearchInsert::Combine(
  duckdb::ExecutionContext& context,
  duckdb::OperatorSinkCombineInput& input) const {
  auto& gstate = input.global_state.Cast<SearchInsertGlobalState>();
  auto& lstate = input.local_state.Cast<SearchInsertLocalState>();
  lstate.rows.Combine(context.client, gstate.table,
                      gstate.sdb_txn->SearchTxn());
  absl::MutexLock lock{&gstate.mutex};
  gstate.insert_count += lstate.insert_count;
  if (lstate.returned && lstate.returned->Count() != 0) {
    gstate.returned->Combine(*lstate.returned);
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
  FinishSearchSink(context, gstate.table, search_txn);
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
  bool return_chunk, bool replace, bool in_place, std::vector<ColumnId> target,
  std::vector<ReplacedColumn> patched,
  std::vector<duckdb::PhysicalIndex> assigned)
  : SereneDBSearchInsert(plan, table, std::move(constraints), std::move(types),
                         estimated_cardinality, return_chunk),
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
  if (_return_chunk) {
    lstate->returned.emplace(context.client, GetTypes());
  }
  return lstate;
}

duckdb::SinkResultType SereneDBSearchUpsert::Sink(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  auto& gstate = input.global_state.Cast<SearchUpsertGlobalState>();
  auto& lstate = input.local_state.Cast<SearchUpsertLocalState>();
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
  if (lstate.returned) {
    lstate.returned->Append(chunk);
  }
  lstate.insert_count += chunk.size();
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
    lstate.rows.Append(context.client, gstate.table, chunk);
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
  FinishSearchSink(context, gstate.table, search_txn);
  if (_in_place) {
    search_txn.CheckConflicts(*gstate.table.store);
  }
  search_txn.CheckKeys(context, *gstate.table.store, _conflict,
                       gstate.arbiter.get());
  return duckdb::SinkFinalizeType::READY;
}

}  // namespace sdb::connector
