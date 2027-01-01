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

#include "server/execution/dml/update.hpp"

#include <absl/algorithm/container.h>

#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <ranges>
#include <utility>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/store.hpp"
#include "server/storage/table_changes.hpp"

namespace sdb::connector {
namespace {

struct SearchUpdateGlobalState final : TableWriteState {
  SearchUpdateGlobalState(duckdb::ClientContext& context,
                          const catalog::Object& target)
    : table{context, target} {
    table.parallel = !duckdb::Executor::Get(context).IsDriverOnly();
  }

  SearchSinkTable table;
  RemovedRows removed;
};

struct SearchUpdateLocalState final : duckdb::LocalSinkState {
  std::optional<RowChecker> checker;
  SearchSinkRows rows;
  irs::DocRemovalBuilder positions;
  search::SegmentRows segment_rows;
  std::optional<search::SegmentPatchBuilder> patches;
  WrittenRows written;
  duckdb::DataChunk new_row;
  duckdb::DataChunk both_rows;
};

}  // namespace

SereneDBSearchUpdate::SereneDBSearchUpdate(duckdb::PhysicalPlan& plan,
                                           const catalog::Object& table,
                                           RowRules rules,
                                           duckdb::LogicalUpdate& update,
                                           duckdb::PhysicalOperator& child)
  : TableWrite{plan, table.header.oid, std::move(update.types),
               update.estimated_cardinality, update.return_chunk},
    _row_id_handling{update.row_id_handling},
    _patch{!update.update_is_del_and_insert},
    _rules{std::move(rules)},
    _row_id{child.GetTypes().size() - 1} {
  plan.Fills(_table);
  if (_rules.parallel_unsafe) {
    plan.SetParallelUnsafe();
  }
  const auto& definition = table.As<catalog::TableDefinition>();
  const auto columns =
    RowColumns(definition) |
    std::views::transform([](const catalog::Column& c) { return &c; }) |
    std::ranges::to<std::vector>();
  const bool whole_row = !_patch || _return_chunk;
  SDB_ASSERT(!whole_row || update.columns.size() == columns.size());
  if (whole_row) {
    _new_row.assign(columns.size(), duckdb::DConstants::INVALID_INDEX);
    _row_types.reserve(columns.size());
    for (const auto* column : columns) {
      _row_types.push_back(column->type);
    }
  }
  for (size_t i = 0; i != update.columns.size(); ++i) {
    const auto index = update.columns[i].index;
    const auto input = irs::utils::downCast<duckdb::BoundReferenceExpression>(
                         *update.expressions[i])
                         .Index();
    if (_patch && i < update.update_column_count) {
      const auto& column = *columns[index];
      _patched.emplace_back(column.storage, column.type, input, column.name);
      if (absl::c_any_of(_rules.not_null, [&](const RowRules::NotNull& rule) {
            return rule.column == index;
          })) {
        _patched_not_null.emplace_back(static_cast<uint32_t>(input),
                                       column.name);
      }
    }
    if (whole_row) {
      _new_row[index] = input;
    }
  }
  _keeps_references =
    !_patch &&
    absl::c_any_of(
      definition.constraints, [](const catalog::Constraint& constraint) {
        return constraint.type == catalog::Constraint::Type::Foreign &&
               !constraint.validated;
      });
  if (_keeps_references) {
    _assigned.reserve(update.update_column_count);
    for (size_t i = 0; i != update.update_column_count; ++i) {
      _assigned.push_back(columns[update.columns[i].index]->storage);
    }
  }
  if (update.capture_old_rows) {
    _old_row = std::move(update.old_row_columns);
  }
  children.emplace_back(child);
}

duckdb::InsertionOrderPreservingMap<std::string>
SereneDBSearchUpdate::ParamsToString() const {
  duckdb::InsertionOrderPreservingMap<std::string> result;
  result["Table"] = _rules.table;
  result["Row Ids"] = magic_enum::enum_name(_row_id_handling);
  if (_patch) {
    result["Patched Columns"] = NamesOf(_patched);
  }
  return result;
}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchUpdate::GetGlobalSinkState(duckdb::ClientContext& context) const {
  auto state = std::make_unique<SearchUpdateGlobalState>(
    context, ConnectionContext::Get(context).View().Get(_table));
  state->removed.Start(context, *state->table.store, _row_id_handling);
  Start(context, state->written);
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchUpdate::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate = std::make_unique<SearchUpdateLocalState>();
  if (!_patch) {
    lstate->checker.emplace(context.client, _rules);
  }
  Start(context.client, lstate->written);
  lstate->new_row.InitializeEmpty(_row_types);
  if (!_old_row.empty()) {
    lstate->both_rows.InitializeEmpty(GetTypes());
  }
  return lstate;
}

duckdb::SinkResultType SereneDBSearchUpdate::Sink(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  auto& gstate =
    irs::utils::downCast<SearchUpdateGlobalState>(input.global_state);
  auto& lstate =
    irs::utils::downCast<SearchUpdateLocalState>(input.local_state);
  if (!gstate.removed.Register(chunk, _row_id)) {
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  ReportProgress(context.client, chunk);
  const auto num_rows = chunk.size();
  auto& new_row = lstate.new_row;
  if (!_new_row.empty()) {
    new_row.ReferenceColumns(chunk, _new_row);
  }

  if (_patch) {
    for (const auto& rule : _patched_not_null) {
      if (duckdb::VectorOperations::HasNull(chunk.data[rule.column])) {
        ThrowNullValue(_rules.table, rule.name, {}, _rules.schema);
      }
    }
    const auto positions = chunk.data[_row_id].Values<int64_t>();
    auto& order = lstate.segment_rows.order;
    order.clear();
    irs::containers::ReserveMore(order, num_rows);
    for (duckdb::idx_t i = 0; i < num_rows; ++i) {
      order.push_back(
        {.word = static_cast<uint64_t>(positions.GetValueUnsafe(i)), .row = i});
    }
    search::PatchSegmentRows(
      lstate.patches, _patched,
      ConnectionContext::Get(context.client)
        .Transaction()
        .Writes()
        .PinnedVersion(context.client, *gstate.table.store)
        .Segments(),
      lstate.segment_rows, chunk);
  } else {
    gstate.removed.Add(chunk.data[_row_id], lstate.positions);
    lstate.checker->Check(new_row);
    if (_keeps_references) {
      ConnectionContext::Get(context.client)
        .Transaction()
        .Writes()
        .KeepReferences(context.client, gstate.table.store, new_row,
                        gstate.table.column_ids, chunk.data[_row_id],
                        _assigned);
    }
    lstate.rows.Append(context.client, gstate.table, new_row);
  }

  if (!_return_chunk) {
    lstate.written.count += num_rows;
  } else if (_old_row.empty()) {
    lstate.written.Add(new_row);
  } else {
    auto& both_rows = lstate.both_rows;
    both_rows.Reset();
    const auto columns = new_row.ColumnCount();
    for (duckdb::idx_t i = 0; i < columns; ++i) {
      both_rows.data[i].Reference(new_row.data[i]);
      both_rows.data[columns + i].Reference(chunk.data[_old_row[i]]);
    }
    both_rows.CheckCardinality(num_rows);
    lstate.written.Add(both_rows);
  }
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType SereneDBSearchUpdate::Combine(
  duckdb::ExecutionContext& context,
  duckdb::OperatorSinkCombineInput& input) const {
  auto& gstate =
    irs::utils::downCast<SearchUpdateGlobalState>(input.global_state);
  auto& lstate =
    irs::utils::downCast<SearchUpdateLocalState>(input.local_state);
  if (lstate.patches && !lstate.patches->Empty()) {
    ConnectionContext::Get(context.client)
      .Transaction()
      .Writes()
      .AddPatches(gstate.table.store, std::move(*lstate.patches).Finish());
  }
  lstate.rows.Combine(context.client, gstate.table);
  absl::MutexLock lock{&gstate.mutex};
  gstate.removed.Take(lstate.positions);
  gstate.written.Take(lstate.written);
  return duckdb::SinkCombineResultType::FINISHED;
}

duckdb::SinkFinalizeType SereneDBSearchUpdate::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  auto& gstate =
    irs::utils::downCast<SearchUpdateGlobalState>(input.global_state);
  auto& writes = ConnectionContext::Get(context).Transaction().Writes();
  FinishSearchSink(context, gstate.table);
  if (!_patch) {
    gstate.removed.Remove(context, gstate.table.store);
  }
  SDB_PARK_ONCE_ON_FAILURE("search_update_before_key_check");
  if (_patch) {
    writes.CheckConflicts(*gstate.table.store);
  } else {
    writes.CheckKeys(context, *gstate.table.store, search::KeyConflict::Unique);
  }
  return duckdb::SinkFinalizeType::READY;
}

}  // namespace sdb::connector
