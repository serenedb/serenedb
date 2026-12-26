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

#include <iresearch/common/enums/row_id_handling.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/main/client_context.hpp>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "catalog/oid.hpp"
#include "connector/row_position_deduplicator.hpp"
#include "search/store.hpp"

namespace sdb::connector {

struct WrittenRows {
  void Add(duckdb::DataChunk& rows);
  template<typename Compute>
  void Add(duckdb::DataChunk& chunk, std::span<const duckdb::idx_t> columns,
           Compute&& compute) {
    if (!returned) {
      count += chunk.size();
      return;
    }
    duckdb::DataChunk rows;
    rows.InitializeEmpty(returned->Types());
    for (size_t i = 0; i != columns.size(); ++i) {
      if (columns[i] == duckdb::DConstants::INVALID_INDEX) {
        compute(rows.data[i]);
      } else {
        rows.data[i].Reference(chunk.data[columns[i]]);
      }
    }
    rows.SetCardinalityUnsafe(chunk.size());
    Add(rows);
  }
  void Take(WrittenRows& rows);

  duckdb::idx_t count = 0;
  std::optional<duckdb::ColumnDataCollection> returned;
};

class RemovedRows final {
 public:
  void Start(duckdb::ClientContext& context, search::Store& store,
             duckdb::RowIdHandling row_ids);
  bool Register(duckdb::DataChunk& chunk, duckdb::idx_t row_id);
  void Add(const duckdb::Vector& row_ids,
           irs::DocRemovalBuilder& positions) const;
  void Take(irs::DocRemovalBuilder& positions);
  void Remove(duckdb::ClientContext& context,
              const std::shared_ptr<search::Store>& store);

 private:
  std::optional<RowPositionDeduplicator> _once;
  std::vector<irs::DocRemovalBuilder> _positions;
};

struct TableWriteState : duckdb::GlobalSinkState {
  absl::Mutex mutex;
  WrittenRows written;
};

class TableWrite : public duckdb::PhysicalOperator {
 public:
  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return true; }
  bool IsSource() const final { return true; }
  std::unique_ptr<duckdb::GlobalSourceState> GetGlobalSourceState(
    duckdb::ClientContext& context) const final;
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
    duckdb::OperatorSourceInput& input) const final;

 protected:
  TableWrite(duckdb::PhysicalPlan& plan, catalog::Oid table,
             std::vector<duckdb::LogicalType> types,
             duckdb::idx_t estimated_cardinality, bool return_chunk);

  void Start(duckdb::ClientContext& context, WrittenRows& rows) const;

  catalog::Oid _table;
  bool _return_chunk;
};

void ReportProgress(duckdb::ClientContext& context,
                    const duckdb::DataChunk& chunk);

}  // namespace sdb::connector
