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

#include <absl/synchronization/mutex.h>

#include <bitset>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/main/client_config.hpp>
#include <iresearch/utils/assert.hpp>
#include <optional>
#include <utility>

#include "catalog/transaction.h"
#include "catalog/view.h"
#include "connector/row_position.h"
#include "search/search_table_changes.h"
#include "search/store.h"
#include "search/table_keys.h"

namespace sdb::connector {
namespace {

struct SearchInsertGlobalState : duckdb::GlobalSinkState {
  SearchInsertGlobalState(duckdb::ClientContext& context,
                          const catalog::Object& target)
    : table{context, target} {}

  SearchSinkTable table;
  absl::Mutex mutex;
  duckdb::idx_t insert_count = 0;
  std::optional<duckdb::ColumnDataCollection> returned;
};

struct SearchUpsertGlobalState final : SearchInsertGlobalState {
  using SearchInsertGlobalState::SearchInsertGlobalState;

  std::unique_ptr<search::ConflictArbiter> arbiter;
};

struct SearchInsertSourceState final : duckdb::GlobalSourceState {
  duckdb::ColumnDataScanState scan;
};

struct SearchInsertLocalState : duckdb::LocalSinkState {
  std::optional<RowChecker> checker;
  SearchSinkRows rows;
  duckdb::idx_t insert_count = 0;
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

void AppendChunk(duckdb::ExecutionContext& context,
                 SearchInsertGlobalState& gstate,
                 SearchInsertLocalState& lstate, duckdb::DataChunk& chunk) {
  lstate.rows.Append(context.client, gstate.table, chunk);
  if (lstate.returned) {
    lstate.returned->Append(chunk);
  }
  lstate.insert_count += chunk.size();
}

}  // namespace

void AppendRows(duckdb::ClientContext& context, const catalog::Object& table,
                duckdb::ColumnDataCollection& rows) {
  const RowRules rules{context, table};
  RowChecker checker{context, rules};
  SearchSinkTable target{context, table};
  SearchSinkRows sink;
  for (auto& chunk : rows.Chunks()) {
    checker.Check(chunk);
    sink.Append(context, target, chunk);
  }
  sink.Combine(context, target);
  FinishSearchSink(context, target);
}

SereneDBSearchInsert::SereneDBSearchInsert(
  duckdb::PhysicalPlan& plan, const catalog::Object& table, RowRules rules,
  std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
  bool return_chunk)
  : duckdb::PhysicalOperator{plan, duckdb::PhysicalOperatorType::EXTENSION,
                             std::move(types), estimated_cardinality},
    _table{table.header.oid},
    _rules{std::move(rules)},
    _return_chunk{return_chunk} {}

SereneDBSearchInsert::SereneDBSearchInsert(duckdb::PhysicalPlan& plan,
                                           duckdb::idx_t estimated_cardinality)
  : duckdb::PhysicalOperator{plan,
                             duckdb::PhysicalOperatorType::EXTENSION,
                             {duckdb::LogicalType::BIGINT},
                             estimated_cardinality} {}

const catalog::Object& SereneDBSearchInsert::Target(
  duckdb::ClientContext& context) const {
  return context.View().Get(_table);
}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchInsert::GetGlobalSinkState(duckdb::ClientContext& context) const {
  auto state =
    std::make_unique<SearchInsertGlobalState>(context, Target(context));
  if (_return_chunk) {
    state->returned.emplace(context, GetTypes());
  }
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchInsert::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate = std::make_unique<SearchInsertLocalState>();
  if (_rules) {
    lstate->checker.emplace(context.client, *_rules);
  }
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
  if (lstate.checker) {
    lstate.checker->Check(chunk);
  }
  AppendChunk(context, gstate, lstate, chunk);
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType SereneDBSearchInsert::Combine(
  duckdb::ExecutionContext& context,
  duckdb::OperatorSinkCombineInput& input) const {
  auto& gstate = input.global_state.Cast<SearchInsertGlobalState>();
  auto& lstate = input.local_state.Cast<SearchInsertLocalState>();
  lstate.rows.Combine(context.client, gstate.table);
  absl::MutexLock lock{&gstate.mutex};
  gstate.insert_count += lstate.insert_count;
  if (lstate.returned && lstate.returned->Count() != 0) {
    gstate.returned->Combine(*lstate.returned);
  }
  return duckdb::SinkCombineResultType::FINISHED;
}

duckdb::SinkFinalizeType SereneDBSearchInsert::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  auto& gstate = input.global_state.Cast<SearchInsertGlobalState>();
  FinishSearchSink(context, gstate.table);
  context.Transaction().Writes().CheckKeys(context, *gstate.table.store,
                                           _conflict);
  return duckdb::SinkFinalizeType::READY;
}

std::unique_ptr<duckdb::GlobalSourceState>
SereneDBSearchInsert::GetGlobalSourceState(duckdb::ClientContext&) const {
  auto state = std::make_unique<SearchInsertSourceState>();
  if (_return_chunk) {
    sink_state->Cast<SearchInsertGlobalState>().returned->InitializeScan(
      state->scan);
  }
  return state;
}

duckdb::SourceResultType SereneDBSearchInsert::GetDataInternal(
  duckdb::ExecutionContext&, duckdb::DataChunk& chunk,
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
  duckdb::PhysicalPlan& plan, const catalog::Object& table, RowRules rules,
  std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
  bool return_chunk, bool replace, bool in_place, std::vector<ColumnId> target,
  std::vector<PatchedColumn> patched)
  : SereneDBSearchInsert{plan,
                         table,
                         std::move(rules),
                         std::move(types),
                         estimated_cardinality,
                         return_chunk},
    _replace{replace},
    _in_place{in_place},
    _target{std::move(target)},
    _patched{std::move(patched)} {
  _conflict = search::KeyConflict::Upsert;
}

duckdb::InsertionOrderPreservingMap<std::string>
SereneDBSearchUpsert::ParamsToString() const {
  duckdb::InsertionOrderPreservingMap<std::string> result;
  result["On Conflict"] = _replace ? "REPLACE" : "DO NOTHING";
  if (!_patched.empty()) {
    result["Patched Columns"] = NamesOf(_patched);
  }
  return result;
}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchUpsert::GetGlobalSinkState(duckdb::ClientContext& context) const {
  const auto& target = Target(context);
  auto state = std::make_unique<SearchUpsertGlobalState>(context, target);
  if (_return_chunk) {
    state->returned.emplace(context, GetTypes());
  }
  state->arbiter = context.Transaction().Writes().ArbitrateConflicts(
    context, state->table.store,
    search::ConflictArbiters(context.View(), target, _target));
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchUpsert::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate = std::make_unique<SearchUpsertLocalState>();
  lstate->checker.emplace(context.client, *_rules);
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
  lstate.checker->Check(chunk);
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
    AppendChunk(context, gstate, lstate, chunk);
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  if (!_in_place) {
    gstate.arbiter->Replace(
      chunk, column_ids,
      [&](duckdb::idx_t, const search::KeyHolder& holder) {
        lstate.replaced.Add(static_cast<uint32_t>(holder.segment), holder.doc);
      },
      lstate.conflict);
    AppendChunk(context, gstate, lstate, chunk);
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
    AppendChunk(context, gstate, lstate, chunk);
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
                           context.client.Transaction()
                             .Writes()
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
  auto& writes = context.client.Transaction().Writes();
  if (!lstate.replaced.Empty()) {
    writes.AddRemoval(context.client, gstate.table.store,
                      std::move(lstate.replaced));
  }
  if (lstate.patches && !lstate.patches->Empty()) {
    writes.AddPatches(gstate.table.store, std::move(*lstate.patches).Finish());
  }
  return SereneDBSearchInsert::Combine(context, input);
}

duckdb::SinkFinalizeType SereneDBSearchUpsert::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  auto& gstate = input.global_state.Cast<SearchUpsertGlobalState>();
  auto& writes = context.Transaction().Writes();
  FinishSearchSink(context, gstate.table);
  if (_in_place) {
    writes.CheckConflicts(*gstate.table.store);
  }
  writes.CheckKeys(context, *gstate.table.store, _conflict,
                   gstate.arbiter.get());
  return duckdb::SinkFinalizeType::READY;
}

}  // namespace sdb::connector
