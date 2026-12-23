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

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>

#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "catalog/entry/search_table.h"
#include "catalog/transaction.h"
#include "connector/column_id.h"
#include "connector/primary_key.h"
#include "connector/row_position_deduplicator.h"
#include "connector/search_sink_rows.h"
#include "search/search_table_changes.h"
#include "search/store.h"

namespace sdb::connector {
namespace {

struct SearchTableDeleteState final : duckdb::GlobalSinkState {
  catalog::SessionTransaction* sdb_txn = nullptr;
  std::optional<RowPositionDeduplicator> deleted_rows;
  std::shared_ptr<search::Store> search_table;
  absl::Mutex mutex;
  std::vector<irs::DocRemovalBuilder> positions;
  duckdb::idx_t delete_count = 0;
  // RETURNING only: the rows this statement removed.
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

}  // namespace

SereneDBSearchDelete::SereneDBSearchDelete(
  duckdb::PhysicalPlan& plan, const catalog::SearchTableEntry& table,
  std::vector<std::unique_ptr<duckdb::Expression>> expressions,
  std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
  const std::vector<duckdb::ColumnIndex>& returned,
  duckdb::RowIdHandling row_id_handling)
  : duckdb::PhysicalOperator(plan, duckdb::PhysicalOperatorType::EXTENSION,
                             std::move(types), estimated_cardinality),
    _table(&table),
    _row_id_handling(row_id_handling) {
  SDB_ASSERT(table.GetRowIdColumns().size() == 1);
  const auto& rowid =
    expressions.front()->Cast<duckdb::BoundReferenceExpression>();
  _rowid = {rowid.Index(), rowid.GetReturnType()};
  auto read = expressions.begin() + 1;
  for (const auto& column : returned) {
    if (!column.IsVirtualColumn()) {
      _returned.push_back(
        (*read++)->Cast<duckdb::BoundReferenceExpression>().Index());
    } else if (column.GetPrimaryIndex() == kColumnIdentifierDocAddress) {
      _returned.push_back(_rowid.input_col_idx);
    } else {
      SDB_ASSERT(column.GetPrimaryIndex() == kColumnIdentifierTableOid);
      _returned.push_back(duckdb::DConstants::INVALID_INDEX);
    }
  }
}

std::string SereneDBSearchDelete::GetName() const { return "DELETE"; }

duckdb::InsertionOrderPreservingMap<std::string>
SereneDBSearchDelete::ParamsToString() const {
  duckdb::InsertionOrderPreservingMap<std::string> result;
  result["Table"] = _table->name.GetIdentifierName();
  result["Row Ids"] = magic_enum::enum_name(_row_id_handling);
  return result;
}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchDelete::GetGlobalSinkState(duckdb::ClientContext& context) const {
  auto& transaction = catalog::SessionOf(context, _table->catalog);
  auto state = std::make_unique<SearchTableDeleteState>();
  state->search_table = _table->Storage();
  transaction.SearchTxn().RegisterWriter(state->search_table, *_table);

  if (_row_id_handling != duckdb::RowIdHandling::ASSUME_UNIQUE) {
    state->deleted_rows.emplace(transaction.SearchTxn()
                                  .PinnedVersion(context, *state->search_table)
                                  .Segments());
  }

  state->sdb_txn = &transaction;
  if (!_returned.empty()) {
    state->returned.emplace(context, GetTypes());
  }
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchDelete::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate = std::make_unique<SearchDeleteLocalState>();
  if (!_returned.empty()) {
    lstate->returned.emplace(context.client, GetTypes());
  }
  return lstate;
}

duckdb::SinkResultType SereneDBSearchDelete::Sink(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  auto& gstate = input.global_state.Cast<SearchTableDeleteState>();
  auto& lstate = input.local_state.Cast<SearchDeleteLocalState>();
  if (gstate.deleted_rows) {
    if (gstate.deleted_rows->Register(chunk, _rowid.input_col_idx) == 0) {
      return duckdb::SinkResultType::NEED_MORE_INPUT;
    }
  } else {
    search::AddRowPositions(lstate.positions, chunk.data[_rowid.input_col_idx]);
  }
  const auto num_rows = chunk.size();
  if (const auto& progress = duckdb::ClientConfig::GetConfig(context.client)
                               .sink_progress_callback) {
    progress(num_rows, chunk.GetAllocationSize());
  }

  if (lstate.returned) {
    AppendReturned(
      *lstate.returned, _returned, chunk, [&](duckdb::Vector& oid) {
        oid.Reference(duckdb::Value::BIGINT(static_cast<int64_t>(_table->oid)),
                      duckdb::count_t(num_rows));
      });
  }

  lstate.delete_count += num_rows;
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType SereneDBSearchDelete::Combine(
  duckdb::ExecutionContext& /*context*/,
  duckdb::OperatorSinkCombineInput& input) const {
  auto& gstate = input.global_state.Cast<SearchTableDeleteState>();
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
  auto& gstate = input.global_state.Cast<SearchTableDeleteState>();
  auto& search_txn = gstate.sdb_txn->SearchTxn();
  auto positions =
    gstate.deleted_rows
      ? std::move(*gstate.deleted_rows).Positions()
      : irs::DocRemovalBuilder::Union(gstate.positions, irs::On(context));
  if (!positions.Empty()) {
    search_txn.AddRemoval(context, gstate.search_table, std::move(positions));
  }
  search_txn.CheckKeys(context, *gstate.search_table,
                       search::KeyConflict::Unique);
  return duckdb::SinkFinalizeType::READY;
}

std::unique_ptr<duckdb::GlobalSourceState>
SereneDBSearchDelete::GetGlobalSourceState(
  duckdb::ClientContext& /*context*/) const {
  auto state = std::make_unique<SearchDeleteSourceState>();
  auto& gstate = sink_state->Cast<SearchTableDeleteState>();
  if (gstate.returned) {
    gstate.returned->InitializeScan(state->scan);
  }
  return state;
}

duckdb::SourceResultType SereneDBSearchDelete::GetDataInternal(
  duckdb::ExecutionContext& /*context*/, duckdb::DataChunk& chunk,
  duckdb::OperatorSourceInput& input) const {
  auto& source = input.global_state.Cast<SearchDeleteSourceState>();
  auto& gstate = sink_state->Cast<SearchTableDeleteState>();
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
