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

#pragma once

#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/oid.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/operator.hpp"
#include "server/planner/operator/row_id_handling.hpp"
#include "server/storage/row_batches.hpp"
#include "server/storage/row_position_deduplicator.hpp"
#include "server/storage/store.hpp"

namespace sdb::connector {

enum class InsertOrder : uint8_t {
  Any,
  OneThread,
  Batches,
};

InsertOrder PlanInsertOrder(duckdb::ClientContext& context,
                            duckdb::PhysicalOperator& source,
                            const catalog::TableDefinition& table);

struct WrittenRows {
  void Add(duckdb::DataChunk& rows, duckdb::optional_idx batch = {});
  void Take(WrittenRows& rows);

  duckdb::idx_t count = 0;
  std::span<const duckdb::idx_t> columns;
  duckdb::DataChunk of_columns;
  std::optional<duckdb::ColumnDataCollection> returned;
  RowBatches batches;
};

class RemovedRows final {
 public:
  void Start(duckdb::ClientContext& context, search::Store& store,
             duckdb::RowIdHandling row_ids);
  bool Register(duckdb::DataChunk& chunk, duckdb::idx_t row_id) {
    if (_of_statement) {
      return _of_statement->Register(chunk, row_id) != 0;
    }
    return !_once || _once->Register(chunk, row_id) != 0;
  }
  void Add(const duckdb::Vector& row_ids,
           irs::DocRemovalBuilder& positions) const;
  void Take(irs::DocRemovalBuilder& positions);
  void Remove(duckdb::ClientContext& context,
              const std::shared_ptr<search::Store>& store);

 private:
  std::optional<RowPositionDeduplicator> _once;
  duckdb::optional_ptr<RowPositionDeduplicator> _of_statement;
  irs::TrackedVector<irs::DocRemovalBuilder> _positions;
};

struct TableWriteState : duckdb::GlobalSinkState {
  absl::Mutex mutex;
  WrittenRows written;
};

class TableWrite : public duckdb::PhysicalOperator {
 public:
  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return _order != InsertOrder::OneThread; }
  bool SinkOrderDependent() const final {
    return _order == InsertOrder::OneThread;
  }
  duckdb::PipelineExternalInputSupport GetExternalInputSupport() const final {
    return _order == InsertOrder::Batches
             ? duckdb::PipelineExternalInputSupport::SUPPORTED
             : duckdb::PipelineExternalInputSupport::UNSUPPORTED;
  }
  duckdb::OperatorPartitionInfo RequiredPartitionInfo() const final {
    return {_order == InsertOrder::Batches, duckdb::DEFAULT_ROW_GROUP_SIZE};
  }
  bool IsSource() const final { return true; }
  std::unique_ptr<duckdb::GlobalSourceState> GetGlobalSourceState(
    duckdb::ClientContext& context) const final;
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
    duckdb::OperatorSourceInput& input) const final;

 protected:
  TableWrite(duckdb::PhysicalPlan& plan, catalog::Oid table,
             std::vector<duckdb::LogicalType> types,
             duckdb::idx_t estimated_cardinality, bool return_chunk,
             InsertOrder order = InsertOrder::Any)
    : duckdb::PhysicalOperator{plan, duckdb::PhysicalOperatorType::TABLE_WRITE,
                               std::move(types), estimated_cardinality},
      _table{table},
      _return_chunk{return_chunk},
      _order{order} {}

  void Start(duckdb::ClientContext& context, WrittenRows& rows) const;

  catalog::Oid _table;
  bool _return_chunk;
  InsertOrder _order;
  std::vector<duckdb::idx_t> _returned_columns;
};

void ReportProgress(duckdb::ClientContext& context,
                    const duckdb::DataChunk& chunk);

}  // namespace sdb::connector
