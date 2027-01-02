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

#include <bitset>
#include <optional>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/keys/table_keys.hpp"
#include "server/storage/row_position.hpp"
#include "server/storage/store.hpp"
#include "server/storage/table_changes.hpp"

namespace sdb::connector {
namespace {

struct SearchInsertGlobalState : TableWriteState {
  SearchInsertGlobalState(duckdb::ClientContext& context,
                          const catalog::Object& target,
                          duckdb::RowIdHandling row_id_handling)
    : table{context, target} {
    table.parallel = !duckdb::Executor::Get(context).IsDriverOnly();
    if (row_id_handling == duckdb::RowIdHandling::KEEP_FIRST_OF_STATEMENT) {
      of_statement =
        ConnectionContext::Get(context).Transaction().Writes().RowsOfStatement(
          context, *table.store);
    }
  }

  SearchSinkTable table;
  duckdb::optional_ptr<RowPositionDeduplicator> of_statement;
  std::unique_ptr<search::ConflictArbiter> arbiter;
};

struct SearchInsertLocalState : duckdb::LocalSinkState {
  SearchInsertLocalState(duckdb::ClientContext& context, const RowRules& rules)
    : checker{context, rules} {}

  duckdb::DataChunk& RowOf(duckdb::DataChunk& chunk) {
    if (row.ColumnCount() == 0) {
      return chunk;
    }
    for (duckdb::idx_t i = 0; i != row.ColumnCount(); ++i) {
      row.data[i].Reference(chunk.data[i]);
    }
    row.SetCardinalityUnsafe(chunk.size());
    return row;
  }

  RowChecker checker;
  SearchSinkRows rows;
  WrittenRows written;
  search::ConflictArbiter::Scratch conflict;
  duckdb::DataChunk row;
};

struct SearchUpsertLocalState final : SearchInsertLocalState {
  using SearchInsertLocalState::SearchInsertLocalState;

  duckdb::SelectionVector kept{STANDARD_VECTOR_SIZE};
  irs::DocRemovalBuilder replaced;
  search::SegmentRows segment_rows;
  std::optional<search::SegmentPatchBuilder> patches;
};

void AppendChunk(duckdb::ExecutionContext& context,
                 SearchInsertGlobalState& gstate,
                 SearchInsertLocalState& lstate, duckdb::DataChunk& chunk) {
  const auto& batch = lstate.partition_info.batch_index;
  lstate.rows.Append(context.client, gstate.table, lstate.RowOf(chunk), batch);
  lstate.written.Add(chunk, batch);
}

}  // namespace

void AppendRows(duckdb::ClientContext& context, const catalog::Object& table,
                absl::FunctionRef<bool(duckdb::DataChunk&)> fill) {
  const RowRules rules{context, nullptr, table};
  RowChecker checker{context, rules};
  SearchSinkTable target{context, table};
  SearchSinkRows sink;
  duckdb::DataChunk rows;
  rows.Initialize(context, target.types);
  for (bool more = true; more;) {
    rows.Reset();
    more = fill(rows);
    checker.Check(rows);
    sink.Append(context, target, rows);
  }
  sink.Combine(context, target);
  FinishSearchSink(context, target);
}

SereneDBSearchInsert::SereneDBSearchInsert(
  duckdb::PhysicalPlan& plan, const catalog::Object& table, RowRules rules,
  std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
  bool return_chunk, InsertOrder order, duckdb::RowIdHandling row_id_handling)
  : TableWrite{plan,
               table.header.oid,
               std::move(types),
               estimated_cardinality,
               return_chunk,
               order},
    _row_id_handling{row_id_handling},
    _rules{std::move(rules)} {
  plan.Fills(_table);
  if (_rules.parallel_unsafe) {
    plan.SetParallelUnsafe();
  }
}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchInsert::GetGlobalSinkState(duckdb::ClientContext& context) const {
  auto state = std::make_unique<SearchInsertGlobalState>(
    context, ConnectionContext::Get(context).View().Get(_table),
    _row_id_handling);
  Start(context, state->written);
  if (_target && state->of_statement) {
    state->arbiter = Arbitrate(context, state->table.store);
  }
  return state;
}

std::unique_ptr<search::ConflictArbiter> SereneDBSearchInsert::Arbitrate(
  duckdb::ClientContext& context,
  const std::shared_ptr<search::Store>& store) const {
  auto& connection = ConnectionContext::Get(context);
  std::vector<irs::field_id> arbiters;
  for (const auto& key : search::ConflictKeys(
         context, connection.View(), connection.View().Get(_table), *_target)) {
    arbiters.push_back(key.field);
  }
  return connection.Transaction().Writes().ArbitrateConflicts(context, store,
                                                              arbiters);
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchInsert::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate =
    std::make_unique<SearchInsertLocalState>(context.client, _rules);
  Start(context.client, lstate->written);
  if (_passed != 0) {
    lstate->row.InitializeEmpty(
      std::vector(GetTypes().begin(), GetTypes().end() - _passed));
  }
  return lstate;
}

duckdb::SinkResultType SereneDBSearchInsert::Sink(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  auto& gstate =
    irs::utils::downCast<SearchInsertGlobalState>(input.global_state);
  auto& lstate =
    irs::utils::downCast<SearchInsertLocalState>(input.local_state);
  if (chunk.size() == 0) {
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  ReportProgress(context.client, chunk);
  auto& row = lstate.RowOf(chunk);
  lstate.checker.Check(row);
  if (gstate.arbiter) {
    gstate.arbiter->Propose(row, gstate.table.column_ids, lstate.conflict);
  }
  AppendChunk(context, gstate, lstate, chunk);
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType SereneDBSearchInsert::Combine(
  duckdb::ExecutionContext& context,
  duckdb::OperatorSinkCombineInput& input) const {
  auto& gstate =
    irs::utils::downCast<SearchInsertGlobalState>(input.global_state);
  auto& lstate =
    irs::utils::downCast<SearchInsertLocalState>(input.local_state);
  lstate.rows.Combine(context.client, gstate.table);
  absl::MutexLock lock{&gstate.mutex};
  gstate.written.Take(lstate.written);
  return duckdb::SinkCombineResultType::FINISHED;
}

duckdb::SinkFinalizeType SereneDBSearchInsert::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  auto& gstate =
    irs::utils::downCast<SearchInsertGlobalState>(input.global_state);
  FinishSearchSink(context, gstate.table);
  ConnectionContext::Get(context).Transaction().Writes().CheckKeys(
    context, *gstate.table.store, _conflict, nullptr,
    _target ? &*_target : nullptr);
  return duckdb::SinkFinalizeType::READY;
}

SereneDBSearchUpsert::SereneDBSearchUpsert(
  duckdb::PhysicalPlan& plan, const catalog::Object& table, RowRules rules,
  std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
  bool return_chunk, InsertOrder order, duckdb::RowIdHandling row_id_handling,
  bool replace, bool in_place, search::ConflictTarget target,
  std::vector<PatchedColumn> patched)
  : SereneDBSearchInsert{plan,
                         table,
                         std::move(rules),
                         std::move(types),
                         estimated_cardinality,
                         return_chunk,
                         order,
                         row_id_handling},
    _replace{replace},
    _in_place{in_place},
    _patched{std::move(patched)} {
  _conflict = search::KeyConflict::Upsert;
  _target = std::move(target);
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
  auto state = std::make_unique<SearchInsertGlobalState>(
    context, ConnectionContext::Get(context).View().Get(_table),
    _row_id_handling);
  Start(context, state->written);
  state->arbiter = Arbitrate(context, state->table.store);
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchUpsert::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate =
    std::make_unique<SearchUpsertLocalState>(context.client, _rules);
  Start(context.client, lstate->written);
  return lstate;
}

duckdb::SinkResultType SereneDBSearchUpsert::Sink(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  auto& gstate =
    irs::utils::downCast<SearchInsertGlobalState>(input.global_state);
  auto& lstate =
    irs::utils::downCast<SearchUpsertLocalState>(input.local_state);
  ReportProgress(context.client, chunk);
  lstate.checker.Check(chunk);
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
  const auto claim = [&](const search::KeyHolder& holder) {
    const auto segment = static_cast<uint32_t>(holder.segment);
    if (gstate.of_statement) {
      gstate.of_statement->Register(segment, holder.doc);
    }
    return segment;
  };
  if (!_in_place) {
    gstate.arbiter->Replace(
      chunk, column_ids,
      [&](duckdb::idx_t, const search::KeyHolder& holder) {
        lstate.replaced.Add(claim(holder), holder.doc);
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
      order.push_back(
        {.word = MakeRowPosition(claim(holder), holder.doc), .row = row});
    },
    lstate.conflict);
  if (order.empty()) {
    AppendChunk(context, gstate, lstate, chunk);
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  const auto& batch = lstate.partition_info.batch_index;
  lstate.written.Add(chunk, batch);
  std::bitset<STANDARD_VECTOR_SIZE> patched_rows;
  for (const auto& [position, row] : order) {
    patched_rows.set(row);
  }
  search::PatchSegmentRows(lstate.patches, _patched,
                           ConnectionContext::Get(context.client)
                             .Transaction()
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
    lstate.rows.Append(context.client, gstate.table, chunk, batch);
  }
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType SereneDBSearchUpsert::Combine(
  duckdb::ExecutionContext& context,
  duckdb::OperatorSinkCombineInput& input) const {
  auto& lstate =
    irs::utils::downCast<SearchUpsertLocalState>(input.local_state);
  auto& gstate =
    irs::utils::downCast<SearchInsertGlobalState>(input.global_state);
  auto& writes = ConnectionContext::Get(context.client).Transaction().Writes();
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
  auto& gstate =
    irs::utils::downCast<SearchInsertGlobalState>(input.global_state);
  auto& writes = ConnectionContext::Get(context).Transaction().Writes();
  FinishSearchSink(context, gstate.table);
  if (_in_place) {
    writes.CheckConflicts(*gstate.table.store);
  }
  writes.CheckKeys(context, *gstate.table.store, _conflict,
                   gstate.arbiter.get());
  return duckdb::SinkFinalizeType::READY;
}

}  // namespace sdb::connector
