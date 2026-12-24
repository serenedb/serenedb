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

#include "connector/duckdb_physical_search_update.h"

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/main/client_config.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <ranges>
#include <utility>

#include "catalog/definition.h"
#include "catalog/transaction.h"
#include "catalog/view.h"
#include "connector/row_position_deduplicator.h"
#include "connector/table_columns.h"
#include "search/search_table_changes.h"
#include "search/store.h"

namespace sdb::connector {
namespace {

struct SearchUpdateGlobalState final : duckdb::GlobalSinkState {
  SearchUpdateGlobalState(duckdb::ClientContext& context,
                          const catalog::Object& target)
    : table{context, target} {}

  SearchSinkTable table;
  std::optional<RowPositionDeduplicator> updated_rows;

  absl::Mutex mutex;
  std::vector<irs::DocRemovalBuilder> positions;
  duckdb::idx_t update_count = 0;
  std::optional<duckdb::ColumnDataCollection> returned;
};

struct SearchUpdateLocalState final : duckdb::LocalSinkState {
  std::optional<RowChecker> checker;
  SearchSinkRows rows;
  irs::DocRemovalBuilder positions;
  search::SegmentRows segment_rows;
  std::optional<search::SegmentPatchBuilder> patches;
  duckdb::idx_t update_count = 0;
  std::optional<duckdb::ColumnDataCollection> returned;
  duckdb::DataChunk new_row;
  duckdb::DataChunk both_rows;
};

struct SearchUpdateSourceState final : duckdb::GlobalSourceState {
  duckdb::ColumnDataScanState scan;
};

}  // namespace

SereneDBSearchUpdate::SereneDBSearchUpdate(duckdb::PhysicalPlan& plan,
                                           const catalog::Object& table,
                                           RowRules rules,
                                           duckdb::LogicalUpdate& update,
                                           duckdb::PhysicalOperator& child)
  : duckdb::PhysicalOperator{plan, duckdb::PhysicalOperatorType::EXTENSION,
                             std::move(update.types),
                             update.estimated_cardinality},
    _table{table.header.oid},
    _rules{std::move(rules)},
    _row_id{child.GetTypes().size() - 1},
    _row_id_handling{update.row_id_handling},
    _return_chunk{update.return_chunk},
    _patch{!update.update_is_del_and_insert} {
  const auto columns =
    RowColumns(table.As<catalog::TableDefinition>()) |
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
    const auto input = update.expressions[i]
                         ->Cast<duckdb::BoundReferenceExpression>()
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
    context, context.View().Get(_table));
  if (_row_id_handling != duckdb::RowIdHandling::ASSUME_UNIQUE) {
    state->updated_rows.emplace(context.Transaction()
                                  .Writes()
                                  .PinnedVersion(context, *state->table.store)
                                  .Segments());
  }
  if (_return_chunk) {
    state->returned.emplace(context, GetTypes());
  }
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchUpdate::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate = std::make_unique<SearchUpdateLocalState>();
  if (!_patch) {
    lstate->checker.emplace(context.client, _rules);
  }
  if (_return_chunk) {
    lstate->returned.emplace(context.client, GetTypes());
  }
  lstate->new_row.InitializeEmpty(_row_types);
  if (!_old_row.empty()) {
    lstate->both_rows.InitializeEmpty(GetTypes());
  }
  return lstate;
}

duckdb::SinkResultType SereneDBSearchUpdate::Sink(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  auto& gstate = input.global_state.Cast<SearchUpdateGlobalState>();
  auto& lstate = input.local_state.Cast<SearchUpdateLocalState>();
  if (gstate.updated_rows &&
      gstate.updated_rows->Register(chunk, _row_id) == 0) {
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  const auto num_rows = chunk.size();
  if (const auto& progress = duckdb::ClientConfig::GetConfig(context.client)
                               .sink_progress_callback) {
    progress(num_rows, chunk.GetAllocationSize());
  }
  auto& new_row = lstate.new_row;
  if (!_new_row.empty()) {
    new_row.ReferenceColumns(chunk, _new_row);
  }

  if (_patch) {
    for (const auto& rule : _patched_not_null) {
      CheckNotNull(_rules, rule, chunk.data[rule.column]);
    }
    const auto positions = chunk.data[_row_id].Values<int64_t>();
    auto& order = lstate.segment_rows.order;
    order.clear();
    irs::containers::ReserveMore(order, num_rows);
    for (duckdb::idx_t i = 0; i < num_rows; ++i) {
      order.emplace_back(static_cast<uint64_t>(positions.GetValueUnsafe(i)),
                         static_cast<duckdb::sel_t>(i));
    }
    search::PatchSegmentRows(
      lstate.patches, _patched,
      context.client.Transaction()
        .Writes()
        .PinnedVersion(context.client, *gstate.table.store)
        .Segments(),
      lstate.segment_rows, chunk);
  } else {
    if (!gstate.updated_rows) {
      search::AddRowPositions(lstate.positions, chunk.data[_row_id]);
    }
    lstate.checker->Check(new_row);
    lstate.rows.Append(context.client, gstate.table, new_row);
  }

  if (lstate.returned && _old_row.empty()) {
    lstate.returned->Append(new_row);
  } else if (lstate.returned) {
    auto& both_rows = lstate.both_rows;
    both_rows.Reset();
    const auto columns = new_row.ColumnCount();
    for (duckdb::idx_t i = 0; i < columns; ++i) {
      both_rows.data[i].Reference(new_row.data[i]);
      both_rows.data[columns + i].Reference(chunk.data[_old_row[i]]);
    }
    both_rows.CheckCardinality(num_rows);
    lstate.returned->Append(both_rows);
  }
  lstate.update_count += num_rows;
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType SereneDBSearchUpdate::Combine(
  duckdb::ExecutionContext& context,
  duckdb::OperatorSinkCombineInput& input) const {
  auto& gstate = input.global_state.Cast<SearchUpdateGlobalState>();
  auto& lstate = input.local_state.Cast<SearchUpdateLocalState>();
  if (lstate.patches && !lstate.patches->Empty()) {
    context.client.Transaction().Writes().AddPatches(
      gstate.table.store, std::move(*lstate.patches).Finish());
  }
  lstate.rows.Combine(context.client, gstate.table);
  absl::MutexLock lock{&gstate.mutex};
  if (!lstate.positions.Empty()) {
    gstate.positions.push_back(std::move(lstate.positions));
  }
  gstate.update_count += lstate.update_count;
  if (lstate.returned && lstate.returned->Count() != 0) {
    gstate.returned->Combine(*lstate.returned);
  }
  return duckdb::SinkCombineResultType::FINISHED;
}

std::unique_ptr<duckdb::GlobalSourceState>
SereneDBSearchUpdate::GetGlobalSourceState(duckdb::ClientContext&) const {
  auto state = std::make_unique<SearchUpdateSourceState>();
  auto& gstate = sink_state->Cast<SearchUpdateGlobalState>();
  if (gstate.returned) {
    gstate.returned->InitializeScan(state->scan);
  }
  return state;
}

duckdb::SourceResultType SereneDBSearchUpdate::GetDataInternal(
  duckdb::ExecutionContext&, duckdb::DataChunk& chunk,
  duckdb::OperatorSourceInput& input) const {
  auto& source = input.global_state.Cast<SearchUpdateSourceState>();
  auto& gstate = sink_state->Cast<SearchUpdateGlobalState>();
  if (gstate.returned) {
    gstate.returned->Scan(source.scan, chunk);
    return chunk.size() == 0 ? duckdb::SourceResultType::FINISHED
                             : duckdb::SourceResultType::HAVE_MORE_OUTPUT;
  }

  chunk.SetCardinalityUnsafe(1);
  chunk.data[0].SetValue(0, duckdb::Value::BIGINT(gstate.update_count));
  return duckdb::SourceResultType::FINISHED;
}

duckdb::SinkFinalizeType SereneDBSearchUpdate::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  auto& gstate = input.global_state.Cast<SearchUpdateGlobalState>();
  auto& writes = context.Transaction().Writes();
  FinishSearchSink(context, gstate.table);
  auto positions =
    !_patch && gstate.updated_rows
      ? std::move(*gstate.updated_rows).Positions()
      : irs::DocRemovalBuilder::Union(gstate.positions, irs::On(context));
  if (!positions.Empty()) {
    writes.AddRemoval(context, gstate.table.store, std::move(positions));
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
