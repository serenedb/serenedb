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

#include "connector/duckdb_physical_search_delete.h"

#include <absl/synchronization/mutex.h>

#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/main/client_config.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <utility>

#include "catalog/transaction.h"
#include "catalog/view.h"
#include "connector/column_id.h"
#include "connector/row_position_deduplicator.h"
#include "search/search_table_changes.h"
#include "search/store.h"
#include "search/writes.h"

namespace sdb::connector {
namespace {

struct SearchDeleteGlobalState final : duckdb::GlobalSinkState {
  std::shared_ptr<search::Store> store;
  std::optional<RowPositionDeduplicator> deleted_rows;
  absl::Mutex mutex;
  std::vector<irs::DocRemovalBuilder> positions;
  duckdb::idx_t delete_count = 0;
  std::optional<duckdb::ColumnDataCollection> returned;
};

struct SearchDeleteLocalState final : duckdb::LocalSinkState {
  irs::DocRemovalBuilder positions;
  duckdb::idx_t delete_count = 0;
  std::optional<duckdb::ColumnDataCollection> returned;
};

struct SearchDeleteSourceState final : duckdb::GlobalSourceState {
  duckdb::ColumnDataScanState scan;
};

duckdb::idx_t InputOf(const duckdb::Expression& expression) {
  return expression.Cast<duckdb::BoundReferenceExpression>().Index();
}

}  // namespace

SereneDBSearchDelete::SereneDBSearchDelete(duckdb::PhysicalPlan& plan,
                                           const catalog::Object& table,
                                           duckdb::LogicalDelete& del,
                                           duckdb::PhysicalOperator& child)
  : duckdb::PhysicalOperator{plan, duckdb::PhysicalOperatorType::EXTENSION,
                             std::move(del.types), del.estimated_cardinality},
    _table{table.header.oid},
    _name{table.header.name},
    _row_id{InputOf(*del.expressions.front())},
    _row_id_handling{del.row_id_handling},
    _return_chunk{del.return_chunk} {
  if (_return_chunk) {
    _returned.reserve(GetTypes().size());
    for (const auto column : del.return_columns) {
      SDB_ASSERT(column != duckdb::DConstants::INVALID_INDEX);
      _returned.push_back(InputOf(*del.expressions[column]));
    }
    for (const auto column : del.returning_virtual_columns) {
      SDB_ASSERT(column == kColumnIdentifierDocAddress ||
                 column == kColumnIdentifierTableOid);
      _returned.push_back(column == kColumnIdentifierDocAddress
                            ? _row_id
                            : duckdb::DConstants::INVALID_INDEX);
    }
    SDB_ASSERT(_returned.size() == GetTypes().size());
  }
  children.emplace_back(child);
}

duckdb::InsertionOrderPreservingMap<std::string>
SereneDBSearchDelete::ParamsToString() const {
  duckdb::InsertionOrderPreservingMap<std::string> result;
  result["Table"] = _name;
  result["Row Ids"] = magic_enum::enum_name(_row_id_handling);
  return result;
}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchDelete::GetGlobalSinkState(duckdb::ClientContext& context) const {
  const auto& table = context.View().Get(_table);
  auto& writes = context.Transaction().Writes();
  auto state = std::make_unique<SearchDeleteGlobalState>();
  state->store = std::static_pointer_cast<search::Store>(table.running);
  writes.RegisterWriter(state->store, table, false);
  if (_row_id_handling != duckdb::RowIdHandling::ASSUME_UNIQUE) {
    state->deleted_rows.emplace(
      writes.PinnedVersion(context, *state->store).Segments());
  }
  if (_return_chunk) {
    state->returned.emplace(context, GetTypes());
  }
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchDelete::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate = std::make_unique<SearchDeleteLocalState>();
  if (_return_chunk) {
    lstate->returned.emplace(context.client, GetTypes());
  }
  return lstate;
}

duckdb::SinkResultType SereneDBSearchDelete::Sink(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  auto& gstate = input.global_state.Cast<SearchDeleteGlobalState>();
  auto& lstate = input.local_state.Cast<SearchDeleteLocalState>();
  if (gstate.deleted_rows) {
    if (gstate.deleted_rows->Register(chunk, _row_id) == 0) {
      return duckdb::SinkResultType::NEED_MORE_INPUT;
    }
  } else {
    search::AddRowPositions(lstate.positions, chunk.data[_row_id]);
  }
  const auto num_rows = chunk.size();
  if (const auto& progress = duckdb::ClientConfig::GetConfig(context.client)
                               .sink_progress_callback) {
    progress(num_rows, chunk.GetAllocationSize());
  }

  if (lstate.returned) {
    duckdb::DataChunk row;
    row.InitializeEmpty(GetTypes());
    for (duckdb::idx_t i = 0; i < row.ColumnCount(); ++i) {
      if (const auto from = _returned[i];
          from != duckdb::DConstants::INVALID_INDEX) {
        row.data[i].Reference(chunk.data[from]);
      } else {
        row.data[i].Reference(
          duckdb::Value::BIGINT(static_cast<int64_t>(_table)),
          duckdb::count_t(num_rows));
      }
    }
    row.SetCardinalityUnsafe(num_rows);
    lstate.returned->Append(row);
  }

  lstate.delete_count += num_rows;
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType SereneDBSearchDelete::Combine(
  duckdb::ExecutionContext&, duckdb::OperatorSinkCombineInput& input) const {
  auto& gstate = input.global_state.Cast<SearchDeleteGlobalState>();
  auto& lstate = input.local_state.Cast<SearchDeleteLocalState>();
  absl::MutexLock lock{&gstate.mutex};
  if (!lstate.positions.Empty()) {
    gstate.positions.push_back(std::move(lstate.positions));
  }
  gstate.delete_count += lstate.delete_count;
  if (lstate.returned && lstate.returned->Count() != 0) {
    gstate.returned->Combine(*lstate.returned);
  }
  return duckdb::SinkCombineResultType::FINISHED;
}

duckdb::SinkFinalizeType SereneDBSearchDelete::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  auto& gstate = input.global_state.Cast<SearchDeleteGlobalState>();
  auto& writes = context.Transaction().Writes();
  auto positions =
    gstate.deleted_rows
      ? std::move(*gstate.deleted_rows).Positions()
      : irs::DocRemovalBuilder::Union(gstate.positions, irs::On(context));
  if (!positions.Empty()) {
    writes.AddRemoval(context, gstate.store, std::move(positions));
  }
  writes.CheckKeys(context, *gstate.store, search::KeyConflict::Unique);
  return duckdb::SinkFinalizeType::READY;
}

std::unique_ptr<duckdb::GlobalSourceState>
SereneDBSearchDelete::GetGlobalSourceState(duckdb::ClientContext&) const {
  auto state = std::make_unique<SearchDeleteSourceState>();
  auto& gstate = sink_state->Cast<SearchDeleteGlobalState>();
  if (gstate.returned) {
    gstate.returned->InitializeScan(state->scan);
  }
  return state;
}

duckdb::SourceResultType SereneDBSearchDelete::GetDataInternal(
  duckdb::ExecutionContext&, duckdb::DataChunk& chunk,
  duckdb::OperatorSourceInput& input) const {
  auto& source = input.global_state.Cast<SearchDeleteSourceState>();
  auto& gstate = sink_state->Cast<SearchDeleteGlobalState>();
  if (gstate.returned) {
    gstate.returned->Scan(source.scan, chunk);
    return chunk.size() == 0 ? duckdb::SourceResultType::FINISHED
                             : duckdb::SourceResultType::HAVE_MORE_OUTPUT;
  }

  chunk.SetCardinalityUnsafe(1);
  chunk.data[0].SetValue(0, duckdb::Value::BIGINT(gstate.delete_count));
  return duckdb::SourceResultType::FINISHED;
}

}  // namespace sdb::connector
