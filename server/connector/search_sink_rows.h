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
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/vector_size.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/main/client_context.hpp>
#include <memory>
#include <span>
#include <vector>

#include "connector/column_id.h"
#include "connector/search_sink_writer.hpp"
#include "search/store.h"
#include "search/writes.h"

namespace sdb::connector {

struct SearchSinkWriter {
  std::span<const irs::WrittenSegment> Seal() {
    sink.reset();
    return trx->Flush(true);
  }

  std::unique_ptr<irs::SegmentSession> trx;
  std::unique_ptr<SearchSinkInsertBaseImpl> sink;
  std::shared_ptr<const catalog::InvertedIndexConfig> config;
  uint64_t version = 0;
  bool waits = false;
};

struct SearchSinkTable {
  bool Inlines(duckdb::idx_t rows, uint64_t bytes) const noexcept {
    return rows <= STANDARD_VECTOR_SIZE && bytes <= buffer_bytes;
  }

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

SearchSinkWriter OpenWriter(duckdb::ClientContext& context,
                            const SearchSinkTable& table, bool waits = false);
void WriteChunk(duckdb::ClientContext& context, const SearchSinkTable& table,
                SearchSinkWriter& writer, duckdb::DataChunk& rows);
void WriteRows(duckdb::ClientContext& context, const SearchSinkTable& table,
               SearchSinkWriter& writer,
               const duckdb::ColumnDataCollection& rows, duckdb::idx_t begin,
               duckdb::idx_t end, const std::shared_ptr<const void>& owner);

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
