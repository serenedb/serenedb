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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <tuple>
#include <utility>

#include "search/search_table_changes.h"

namespace sdb::connector {
namespace {

SearchSinkWriter OpenWriter(duckdb::ClientContext& context,
                            const SearchSinkTable& table) {
  SearchSinkWriter writer{
    .trx = std::make_unique<irs::SegmentSession>(table.store->Session()),
  };
  auto made = MakeSearchTableInsertSink(*writer.trx, *table.store,
                                        *table.catalog, context);
  writer.sink = std::move(made.sink);
  writer.version = made.version;
  return writer;
}

void WriteRows(duckdb::ClientContext& context, const SearchSinkTable& table,
               SearchSinkWriter& writer, duckdb::ColumnDataCollection& rows) {
  for (auto& chunk : rows.Chunks()) {
    WriteChunkToSearchSink(*writer.sink, chunk, table.column_ids,
                           table.table_id, context);
  }
}

void NoteBatches(SearchSinkTable& table, std::span<const BatchStart> batches,
                 std::span<const irs::WrittenSegment> flushed) {
  if (batches.empty()) {
    return;
  }
  absl::MutexLock lock{&table.pool_mutex};
  size_t at = 0;
  uint64_t begin = 0;
  for (const auto& written : flushed) {
    const auto end = begin + written.segment->Docs();
    for (auto row = begin; row != end;) {
      while (at + 1 != batches.size() && batches[at + 1].row <= row) {
        ++at;
      }
      const auto next =
        at + 1 != batches.size() ? std::min(end, batches[at + 1].row) : end;
      table.batches.push_back({
        .batch = batches[at].batch,
        .offset = row - batches[at].row,
        .rows = {.segment = written.segment->Id(),
                 .row = row - begin,
                 .rows = next - row},
      });
      row = next;
    }
    begin = end;
  }
}

void WriteOut(duckdb::ClientContext& context, SearchSinkTable& table,
              duckdb::ColumnDataCollection& rows,
              std::span<const BatchStart> batches, search::Writes& writes) {
  auto writer = OpenWriter(context, table);
  WriteRows(context, table, writer, rows);
  writer.sink.reset();
  const auto flushed = writer.trx->Flush(true);
  NoteBatches(table, batches, flushed);
  writes.AddOwnSegments(context, table.store, std::move(writer.trx), flushed,
                        writer.version, !batches.empty());
}

std::unique_ptr<duckdb::ColumnDataCollection> InBatchOrder(
  duckdb::ClientContext& context, const SearchSinkTable& table,
  std::unique_ptr<duckdb::ColumnDataCollection> rows,
  std::span<const BatchStart> batches) {
  struct Part {
    duckdb::idx_t batch = 0;
    uint64_t begin = 0;
    uint64_t end = 0;
  };
  std::vector<Part> parts;
  parts.reserve(batches.size());
  for (size_t i = 0; i != batches.size(); ++i) {
    parts.push_back({
      .batch = batches[i].batch,
      .begin = batches[i].row,
      .end = i + 1 != batches.size() ? batches[i + 1].row : rows->Count(),
    });
  }
  const auto by_batch = [](const Part& lhs, const Part& rhs) {
    return lhs.batch < rhs.batch;
  };
  if (absl::c_is_sorted(parts, by_batch)) {
    return rows;
  }
  absl::c_sort(parts, by_batch);
  auto ordered = std::make_unique<duckdb::ColumnDataCollection>(
    duckdb::BufferManager::GetBufferManager(context), table.types);
  duckdb::ColumnDataScanState scan;
  rows->InitializeScan(scan);
  duckdb::DataChunk chunk;
  rows->InitializeScanChunk(scan, chunk);
  duckdb::DataChunk part_rows;
  part_rows.InitializeEmpty(table.types);
  for (const auto& part : parts) {
    for (auto row = part.begin; row != part.end;) {
      [[maybe_unused]] const bool found = rows->Seek(row, scan, chunk);
      SDB_ASSERT(found);
      const auto end = std::min<uint64_t>(part.end, scan.next_row_index);
      part_rows.Slice(chunk, row - scan.current_row_index,
                      end - scan.current_row_index);
      ordered->Append(part_rows);
      row = end;
    }
  }
  return ordered;
}

}  // namespace

void SearchSinkRows::Append(duckdb::ClientContext& context,
                            SearchSinkTable& table, duckdb::DataChunk& rows,
                            duckdb::optional_idx batch) {
  if (batch.IsValid() &&
      (_batches.empty() || _batches.back().batch != batch.GetIndex())) {
    _batches.push_back({.batch = batch.GetIndex(), .row = _count});
  }
  _count += rows.size();
  if (_writer.sink) {
    WriteChunkToSearchSink(*_writer.sink, rows, table.column_ids,
                           table.table_id, context);
    return;
  }
  if (!_rows) {
    _rows = std::make_unique<duckdb::ColumnDataCollection>(
      duckdb::BufferManager::GetBufferManager(context), table.types);
  }
  _rows->Append(rows);
  _bytes += rows.GetDataSize();
  if (_rows->Count() <= STANDARD_VECTOR_SIZE && _bytes <= table.buffer_bytes) {
    return;
  }
  _writer = OpenWriter(context, table);
  WriteRows(context, table, _writer, *_rows);
  _rows.reset();
  _bytes = 0;
}

void SearchSinkRows::Seal() {
  if (!_writer.sink) {
    return;
  }
  _writer.sink.reset();
  _flushed = _writer.trx->Flush(true);
}

void SearchSinkRows::Combine(duckdb::ClientContext& context,
                             SearchSinkTable& table, search::Writes& writes) {
  if (_writer.trx) {
    Seal();
    NoteBatches(table, _batches, _flushed);
    writes.AddOwnSegments(context, table.store, std::move(_writer.trx),
                          _flushed, _writer.version, !_batches.empty());
    return;
  }
  if (!_rows) {
    return;
  }
  std::unique_ptr<duckdb::ColumnDataCollection> full;
  std::vector<BatchStart> batches;
  {
    absl::MutexLock lock{&table.pool_mutex};
    irs::containers::ReserveMore(table.pool_batches, _batches.size());
    for (const auto& [batch, row] : _batches) {
      table.pool_batches.push_back(
        {.batch = batch, .row = row + (table.pool ? table.pool->Count() : 0)});
    }
    search::AppendRows(table.pool, std::move(_rows));
    table.pool_bytes += std::exchange(_bytes, 0);
    if (table.pool_bytes > table.buffer_bytes) {
      full = std::move(table.pool);
      batches = std::exchange(table.pool_batches, {});
      table.pool_bytes = 0;
    }
  }
  if (full) {
    WriteOut(context, table, *full, batches, writes);
  }
}

void FinishSearchSink(duckdb::ClientContext& context, SearchSinkTable& table,
                      search::Writes& writes) {
  std::unique_ptr<duckdb::ColumnDataCollection> pool;
  std::vector<BatchStart> starts;
  uint64_t bytes = 0;
  bool written = false;
  {
    absl::MutexLock lock{&table.pool_mutex};
    pool = std::move(table.pool);
    starts = std::exchange(table.pool_batches, {});
    bytes = std::exchange(table.pool_bytes, 0);
    written = !table.batches.empty();
  }
  if (pool && written) {
    WriteOut(context, table, *pool, starts, writes);
  } else if (pool) {
    writes.AddInlineRows(context, table.store, table.column_ids, *table.catalog,
                         InBatchOrder(context, table, std::move(pool), starts),
                         bytes, table.buffer_bytes);
  }
  absl::MutexLock lock{&table.pool_mutex};
  auto batches = std::exchange(table.batches, {});
  if (batches.empty()) {
    return;
  }
  absl::c_sort(batches, [](const BatchRows& lhs, const BatchRows& rhs) {
    return std::tie(lhs.batch, lhs.offset) < std::tie(rhs.batch, rhs.offset);
  });
  std::vector<search::PlacedRows> rows;
  rows.reserve(batches.size());
  for (const auto& batch : batches) {
    rows.push_back(batch.rows);
  }
  writes.PlaceRows(table.store, rows);
}

}  // namespace sdb::connector
