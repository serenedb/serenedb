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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/index/segment/session.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/object.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/index/sink_writer.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/row_batches.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {

struct PatchedColumn {
  irs::field_id field = 0;
  duckdb::LogicalType type;
  duckdb::idx_t input = 0;
  std::string name;
};

std::string NamesOf(std::span<const PatchedColumn> columns);

struct SearchSinkWriter {
  search::LayoutPtr layout;
  std::unique_ptr<irs::SegmentSession> trx;
  std::unique_ptr<SearchSinkInsertBaseImpl> sink;
  std::span<const irs::WrittenSegment> flushed;
  RowBatches batches;
};

struct BufferedRows {
  std::unique_ptr<duckdb::ColumnDataCollection> rows;
  RowBatches batches;
  uint64_t bytes = 0;
};

struct PlacedBatch {
  duckdb::idx_t batch = 0;
  uint64_t offset = 0;
  search::PlacedRows rows;
};

struct SearchSinkTable {
  SearchSinkTable(duckdb::ClientContext& context, const catalog::Object& table);
  SearchSinkTable(std::shared_ptr<search::Store> store,
                  const catalog::TableDefinition& definition,
                  search::LayoutPtr layout);

  std::shared_ptr<search::Store> store;
  search::LayoutPtr layout;
  std::vector<ColumnId> column_ids;
  std::vector<duckdb::LogicalType> types;
  uint64_t buffer_bytes = 0;
  bool parallel = false;
  absl::Mutex pool_mutex;
  BufferedRows pool ABSL_GUARDED_BY(pool_mutex);
  irs::TrackedVector<SearchSinkWriter> sealed ABSL_GUARDED_BY(pool_mutex);
  irs::TrackedVector<PlacedBatch> batches ABSL_GUARDED_BY(pool_mutex);
};

class SearchSinkRows {
 public:
  void Append(duckdb::ClientContext& context, SearchSinkTable& table,
              duckdb::DataChunk& rows, duckdb::optional_idx batch = {});
  void Seal();
  void Combine(duckdb::ClientContext& context, SearchSinkTable& table);

 private:
  BufferedRows _buffered;
  SearchSinkWriter _writer;
};

void FinishSearchSink(duckdb::ClientContext& context, SearchSinkTable& table);

}  // namespace sdb::connector
