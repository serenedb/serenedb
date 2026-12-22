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

#include "connector/search_sink_rows.h"

#include <iresearch/formats/column/immutable_payloads.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/utils/assert.hpp>
#include <utility>

#include "search/search_table_changes.h"

namespace sdb::connector {
namespace {

void HandOver(duckdb::ClientContext& context, const SearchSinkTable& table,
              SearchSinkWriter& writer, search::Writes& writes) {
  const auto flushed = writer.Seal();
  writes.AddOwnSegments(context, table.store, std::move(writer.trx), flushed,
                        writer.version);
}

}  // namespace

SearchSinkWriter OpenWriter(duckdb::ClientContext& context,
                            const SearchSinkTable& table, bool waits) {
  SearchSinkWriter writer{
    .trx = std::make_unique<irs::SegmentSession>(
      waits ? table.store->WaitingSession() : table.store->Session()),
    .waits = waits,
  };
  auto made = MakeSearchTableInsertSink(*writer.trx, *table.store,
                                        *table.catalog, context);
  writer.sink = std::move(made.sink);
  writer.config = std::move(made.config);
  writer.version = made.version;
  return writer;
}

void WriteChunk(duckdb::ClientContext& context, const SearchSinkTable& table,
                SearchSinkWriter& writer, duckdb::DataChunk& rows) {
  WriteChunkToSearchSink(*writer.sink, rows, table.column_ids, table.table_id,
                         context, {}, /*index=*/!writer.waits);
}

void WriteRows(duckdb::ClientContext& context, const SearchSinkTable& table,
               SearchSinkWriter& writer,
               const duckdb::ColumnDataCollection& rows, duckdb::idx_t begin,
               duckdb::idx_t end, const std::shared_ptr<const void>& owner) {
  duckdb::ColumnDataScanState scan;
  rows.InitializeScan(scan);
  duckdb::DataChunk chunk;
  rows.InitializeScanChunk(scan, chunk);
  for (bool more = begin != end && rows.Seek(begin, scan, chunk); more;
       more = scan.next_row_index < end && rows.Scan(scan, chunk)) {
    SDB_ASSERT(scan.current_row_index >= begin && scan.next_row_index <= end);
    if (owner) {
      for (auto& column : chunk.data) {
        irs::CertifyPayloads(column, owner);
      }
    }
    WriteChunk(context, table, writer, chunk);
  }
}

void SearchSinkRows::Append(duckdb::ClientContext& context,
                            SearchSinkTable& table, duckdb::DataChunk& rows) {
  if (_writer.sink) {
    WriteChunk(context, table, _writer, rows);
    return;
  }
  if (!_rows) {
    _rows = std::make_unique<duckdb::ColumnDataCollection>(
      duckdb::BufferManager::GetBufferManager(context), table.types);
  }
  _rows->Append(rows);
  _bytes += rows.GetDataSize();
  if (table.Inlines(_rows->Count(), _bytes)) {
    return;
  }
  _writer = OpenWriter(context, table);
  WriteRows(context, table, _writer, *_rows, 0, _rows->Count(), nullptr);
  _rows.reset();
  _bytes = 0;
}

void SearchSinkRows::Seal() {
  if (_writer.sink) {
    _flushed = _writer.Seal();
  }
}

void SearchSinkRows::Combine(duckdb::ClientContext& context,
                             SearchSinkTable& table, search::Writes& writes) {
  if (_writer.trx) {
    Seal();
    writes.AddOwnSegments(context, table.store, std::move(_writer.trx),
                          _flushed, _writer.version);
    return;
  }
  if (!_rows) {
    return;
  }
  std::unique_ptr<duckdb::ColumnDataCollection> full;
  {
    absl::MutexLock lock{&table.pool_mutex};
    search::AppendRows(table.pool, std::move(_rows));
    table.pool_bytes += std::exchange(_bytes, 0);
    if (table.pool_bytes > table.buffer_bytes) {
      full = std::move(table.pool);
      table.pool_bytes = 0;
    }
  }
  if (full) {
    auto writer = OpenWriter(context, table);
    WriteRows(context, table, writer, *full, 0, full->Count(), nullptr);
    HandOver(context, table, writer, writes);
  }
}

void FinishSearchSink(duckdb::ClientContext& context, SearchSinkTable& table,
                      search::Writes& writes) {
  absl::MutexLock lock{&table.pool_mutex};
  if (table.pool) {
    writes.AddInlineRows(context, table.store, table.column_ids, *table.catalog,
                         std::move(table.pool),
                         std::exchange(table.pool_bytes, 0),
                         table.buffer_bytes);
  }
}

}  // namespace sdb::connector
