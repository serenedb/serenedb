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
#include "server/catalog/catalog.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/index/segment/session.hpp"
#include "server/session/client_context.hpp"
#include <memory>
#include <span>
#include <vector>

#include "server/catalog/column_id.hpp"
#include "server/execution/index/sink_writer.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {

struct SearchSinkWriter {
  std::unique_ptr<irs::SegmentSession> trx;
  std::unique_ptr<SearchSinkInsertBaseImpl> sink;
  uint64_t version = 0;
};

struct SearchSinkTable {
  std::shared_ptr<search::Store> store;
  duckdb::Catalog* catalog = nullptr;
  duckdb::idx_t table_id = 0;
  std::vector<ColumnId> column_ids;
  std::vector<duckdb::LogicalType> types;
  uint64_t buffer_bytes = 0;
  absl::Mutex pool_mutex;
  std::unique_ptr<duckdb::ColumnDataCollection> pool
    ABSL_GUARDED_BY(pool_mutex);
  uint64_t pool_bytes ABSL_GUARDED_BY(pool_mutex) = 0;
};

class SearchSinkRows {
 public:
  void Append(duckdb::ClientContext& context, SearchSinkTable& table,
              duckdb::DataChunk& rows);
  void Seal();
  void Combine(duckdb::ClientContext& context, SearchSinkTable& table,
               search::Writes& writes);

 private:
  uint64_t _bytes = 0;
  std::unique_ptr<duckdb::ColumnDataCollection> _rows;
  SearchSinkWriter _writer;
  std::span<const irs::WrittenSegment> _flushed;
};

void FinishSearchSink(duckdb::ClientContext& context, SearchSinkTable& table,
                      search::Writes& writes);

}  // namespace sdb::connector
