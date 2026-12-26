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
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/types.hpp>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "catalog/object.hpp"
#include "connector/column_id.hpp"
#include "connector/search_sink_writer.hpp"
#include "search/layout.hpp"
#include "search/store.hpp"
#include "search/writes.hpp"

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
  absl::Mutex pool_mutex;
  std::unique_ptr<duckdb::ColumnDataCollection> pool
    ABSL_GUARDED_BY(pool_mutex);
  uint64_t pool_bytes ABSL_GUARDED_BY(pool_mutex) = 0;
  std::vector<SearchSinkWriter> sealed ABSL_GUARDED_BY(pool_mutex);
};

class SearchSinkRows {
 public:
  void Append(duckdb::ClientContext& context, SearchSinkTable& table,
              duckdb::DataChunk& rows);
  void Seal();
  void Combine(duckdb::ClientContext& context, SearchSinkTable& table);

 private:
  uint64_t _bytes = 0;
  std::unique_ptr<duckdb::ColumnDataCollection> _rows;
  SearchSinkWriter _writer;
};

void FinishSearchSink(duckdb::ClientContext& context, SearchSinkTable& table);

template<typename Compute>
void AppendReturned(duckdb::ColumnDataCollection& returned,
                    std::span<const duckdb::idx_t> columns,
                    duckdb::DataChunk& chunk, Compute&& compute) {
  duckdb::DataChunk rows;
  rows.InitializeEmpty(returned.Types());
  for (size_t i = 0; i != columns.size(); ++i) {
    if (columns[i] == duckdb::DConstants::INVALID_INDEX) {
      compute(rows.data[i]);
    } else {
      rows.data[i].Reference(chunk.data[columns[i]]);
    }
  }
  rows.SetCardinalityUnsafe(chunk.size());
  returned.Append(rows);
}

}  // namespace sdb::connector
