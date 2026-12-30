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

#include "server/execution/dml/table_write.hpp"

#include <utility>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/table_changes.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {
namespace {

struct TableWriteSourceState final : duckdb::GlobalSourceState {
  duckdb::ColumnDataScanState scan;
};

}  // namespace

InsertOrder PlanInsertOrder(duckdb::ClientContext& context,
                            duckdb::PhysicalOperator& source,
                            const catalog::TableDefinition& table) {
  using Planner = duckdb::PhysicalPlanGenerator;
  if (!table.sort.empty() ||
      !duckdb::Settings::Get<duckdb::PreserveInsertionOrderSetting>(context) ||
      !Planner::PreserveInsertionOrder(context, source)) {
    return InsertOrder::Any;
  }
  return Planner::UseBatchIndex(context, source) ? InsertOrder::Batches
                                                 : InsertOrder::OneThread;
}

void WrittenRows::Add(duckdb::DataChunk& rows, duckdb::optional_idx batch) {
  count += rows.size();
  if (!returned) {
    return;
  }
  if (columns.empty()) {
    returned->Append(rows);
  } else {
    of_columns.ReferenceColumns(rows, columns);
    returned->Append(of_columns);
  }
  batches.Add(batch, rows.size());
}

void WrittenRows::Take(WrittenRows& rows) {
  count += rows.count;
  if (rows.returned && rows.returned->Count() != 0) {
    returned->Combine(*rows.returned);
    batches.Append(rows.batches);
  }
}

void RemovedRows::Start(duckdb::ClientContext& context, search::Store& store,
                        duckdb::RowIdHandling row_ids) {
  if (row_ids != duckdb::RowIdHandling::ASSUME_UNIQUE) {
    _once.emplace(ConnectionContext::Get(context)
                    .Transaction()
                    .Writes()
                    .PinnedVersion(context, store)
                    .Segments());
  }
}

bool RemovedRows::Register(duckdb::DataChunk& chunk, duckdb::idx_t row_id) {
  return !_once || _once->Register(chunk, row_id) != 0;
}

void RemovedRows::Add(const duckdb::Vector& row_ids,
                      irs::DocRemovalBuilder& positions) const {
  if (!_once) {
    search::AddRowPositions(positions, row_ids);
  }
}

void RemovedRows::Take(irs::DocRemovalBuilder& positions) {
  if (!positions.Empty()) {
    _positions.push_back(std::move(positions));
  }
}

void RemovedRows::Remove(duckdb::ClientContext& context,
                         const std::shared_ptr<search::Store>& store) {
  auto positions =
    _once ? std::move(*_once).Positions()
          : irs::DocRemovalBuilder::Union(_positions, irs::On(context));
  if (!positions.Empty()) {
    ConnectionContext::Get(context).Transaction().Writes().AddRemoval(
      context, store, std::move(positions));
  }
}

TableWrite::TableWrite(duckdb::PhysicalPlan& plan, catalog::Oid table,
                       std::vector<duckdb::LogicalType> types,
                       duckdb::idx_t estimated_cardinality, bool return_chunk,
                       InsertOrder order)
  : duckdb::PhysicalOperator{plan, duckdb::PhysicalOperatorType::EXTENSION,
                             std::move(types), estimated_cardinality},
    _table{table},
    _return_chunk{return_chunk},
    _order{order} {}

void TableWrite::Start(duckdb::ClientContext& context,
                       WrittenRows& rows) const {
  if (!_return_chunk) {
    return;
  }
  rows.returned.emplace(context, GetTypes());
  if (!_returned_columns.empty()) {
    rows.columns = _returned_columns;
    rows.of_columns.InitializeEmpty(GetTypes());
  }
}

std::unique_ptr<duckdb::GlobalSourceState> TableWrite::GetGlobalSourceState(
  duckdb::ClientContext& context) const {
  auto state = std::make_unique<TableWriteSourceState>();
  if (_return_chunk) {
    auto& written = irs::utils::downCast<TableWriteState>(*sink_state).written;
    SortByBatch(context, std::exchange(written.batches, {}), *written.returned);
    written.returned->InitializeScan(state->scan);
  }
  return state;
}

duckdb::SourceResultType TableWrite::GetDataInternal(
  duckdb::ExecutionContext&, duckdb::DataChunk& chunk,
  duckdb::OperatorSourceInput& input) const {
  auto& written = irs::utils::downCast<TableWriteState>(*sink_state).written;
  if (_return_chunk) {
    written.returned->Scan(
      irs::utils::downCast<TableWriteSourceState>(input.global_state).scan,
      chunk);
    return chunk.size() == 0 ? duckdb::SourceResultType::FINISHED
                             : duckdb::SourceResultType::HAVE_MORE_OUTPUT;
  }
  chunk.SetCardinalityUnsafe(1);
  chunk.data[0].SetValue(0, duckdb::Value::BIGINT(written.count));
  return duckdb::SourceResultType::FINISHED;
}

void ReportProgress(duckdb::ClientContext& context,
                    const duckdb::DataChunk& chunk) {
  if (const auto& progress =
        ConnectionContext::Get(context).sink_progress_callback) {
    progress(chunk.size(), chunk.GetAllocationSize());
  }
}

}  // namespace sdb::connector
