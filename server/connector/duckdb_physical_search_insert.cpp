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

#include "connector/duckdb_physical_search_insert.hpp"

#include <iresearch/common/enums/merge_action_type.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <optional>
#include <utility>

#include "catalog/transaction.hpp"
#include "catalog/view.hpp"
#include "connector/row_position.hpp"
#include "search/search_table_changes.hpp"
#include "search/store.hpp"
#include "search/table_keys.hpp"

namespace sdb::connector {
namespace {

struct SearchInsertGlobalState : TableWriteState {
  SearchInsertGlobalState(duckdb::ClientContext& context,
                          const catalog::Object& target)
    : table{context, target} {}

  SearchSinkTable table;
};

struct SearchUpsertGlobalState final : SearchInsertGlobalState {
  using SearchInsertGlobalState::SearchInsertGlobalState;

  std::unique_ptr<search::ConflictArbiter> arbiter;
};

struct SearchInsertLocalState : duckdb::LocalSinkState {
  SearchInsertLocalState(duckdb::ClientContext& context, const RowRules& rules)
    : checker{context, rules} {}

  RowChecker checker;
  SearchSinkRows rows;
  WrittenRows written;
};

struct SearchUpsertLocalState final : SearchInsertLocalState {
  using SearchInsertLocalState::SearchInsertLocalState;

  duckdb::SelectionVector kept{STANDARD_VECTOR_SIZE};
  irs::DocRemovalBuilder replaced;
  search::SegmentRows segment_rows;
  search::ConflictArbiter::Scratch conflict;
  std::optional<search::SegmentPatchBuilder> patches;
};

void AppendChunk(duckdb::ExecutionContext& context,
                 SearchInsertGlobalState& gstate,
                 SearchInsertLocalState& lstate, duckdb::DataChunk& chunk) {
  lstate.rows.Append(context.client, gstate.table, chunk);
  lstate.written.Add(chunk);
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
  bool return_chunk)
  : TableWrite{plan, table.header.oid, std::move(types), estimated_cardinality,
               return_chunk},
    _rules{std::move(rules)} {}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchInsert::GetGlobalSinkState(duckdb::ClientContext& context) const {
  auto state = std::make_unique<SearchInsertGlobalState>(
    context, context.View().Get(_table));
  Start(context, state->written);
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchInsert::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate =
    std::make_unique<SearchInsertLocalState>(context.client, _rules);
  Start(context.client, lstate->written);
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
  lstate.checker.Check(chunk);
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
  context.Transaction().Writes().CheckKeys(context, *gstate.table.store,
                                           _conflict);
  return duckdb::SinkFinalizeType::READY;
}

SereneDBSearchUpsert::SereneDBSearchUpsert(
  duckdb::PhysicalPlan& plan, const catalog::Object& table, RowRules rules,
  std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
  bool return_chunk, bool replace, bool in_place, search::ConflictTarget target,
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
  const auto& target = context.View().Get(_table);
  auto state = std::make_unique<SearchUpsertGlobalState>(context, target);
  Start(context, state->written);
  std::vector<irs::field_id> arbiters;
  for (const auto& key :
       search::ConflictKeys(context.View(), target, _target)) {
    arbiters.push_back(key.field);
  }
  state->arbiter = context.Transaction().Writes().ArbitrateConflicts(
    context, state->table.store, arbiters);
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
    irs::utils::downCast<SearchUpsertGlobalState>(input.global_state);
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
  Rows replaced;
  auto& order = lstate.segment_rows.order;
  order.clear();
  gstate.arbiter->Replace(
    chunk, column_ids,
    [&](duckdb::idx_t row, const search::KeyHolder& holder) {
      const auto segment = static_cast<uint32_t>(holder.segment);
      replaced.set(row);
      if (_in_place) {
        order.emplace_back(MakeRowPosition(segment, holder.doc),
                           static_cast<duckdb::sel_t>(row));
      } else {
        lstate.replaced.Add(segment, holder.doc);
      }
    },
    lstate.conflict);
  if (order.empty()) {
    lstate.rows.Append(context.client, gstate.table, chunk);
    AddWritten(lstate.written, chunk, replaced);
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  AddWritten(lstate.written, chunk, replaced);
  search::PatchSegmentRows(lstate.patches, _patched,
                           context.client.Transaction()
                             .Writes()
                             .PinnedVersion(context.client, *gstate.table.store)
                             .Segments(),
                           lstate.segment_rows, chunk);
  duckdb::idx_t inserted = 0;
  for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
    if (!replaced[row]) {
      lstate.kept.set_index(inserted++, row);
    }
  }
  if (inserted != 0) {
    chunk.Slice(lstate.kept, inserted);
    lstate.rows.Append(context.client, gstate.table, chunk);
  }
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

void SereneDBSearchUpsert::AddWritten(WrittenRows& written,
                                      duckdb::DataChunk& chunk,
                                      const Rows& replaced) const {
  const auto columns = chunk.ColumnCount();
  if (!written.returned || columns == GetTypes().size()) {
    written.Add(chunk);
    return;
  }
  duckdb::Vector action{duckdb::LogicalType::VARCHAR, chunk.size()};
  auto* actions = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(action);
  for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
    actions[row] = duckdb::MergeActionName(
      replaced[row] ? duckdb::MergeActionType::MERGE_UPDATE
                    : duckdb::MergeActionType::MERGE_INSERT);
  }
  duckdb::FlatVector::SetSize(action, chunk.size());
  duckdb::DataChunk rows;
  rows.InitializeEmpty(GetTypes());
  for (duckdb::idx_t column = 0; column != columns; ++column) {
    rows.data[column].Reference(chunk.data[column]);
  }
  rows.data[columns].Reference(action);
  rows.SetCardinalityUnsafe(chunk.size());
  written.Add(rows);
}

duckdb::SinkCombineResultType SereneDBSearchUpsert::Combine(
  duckdb::ExecutionContext& context,
  duckdb::OperatorSinkCombineInput& input) const {
  auto& lstate =
    irs::utils::downCast<SearchUpsertLocalState>(input.local_state);
  auto& gstate =
    irs::utils::downCast<SearchUpsertGlobalState>(input.global_state);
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
  auto& gstate =
    irs::utils::downCast<SearchUpsertGlobalState>(input.global_state);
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
