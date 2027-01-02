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

#include "server/execution/index/sink_rows.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <tuple>
#include <utility>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/constant.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/transaction.hpp"
#include "server/planner/index/expression.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/table_changes.hpp"

namespace sdb::connector {
namespace {

uint64_t InlineBytes(const duckdb::DataChunk& rows) {
  uint64_t bytes = 0;
  for (const auto& column : rows.data) {
    auto size = column.GetDataSize();
    if (column.GetType().InternalType() == duckdb::PhysicalType::VARCHAR &&
        column.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR &&
        !duckdb::ConstantVector::IsNull(column)) {
      const auto& text =
        duckdb::ConstantVector::GetData<duckdb::string_t>(column)[0];
      if (!text.IsInlined()) {
        size = std::max(size, rows.size() * (sizeof(text) + text.GetSize()));
      }
    }
    bytes += size;
  }
  return bytes;
}

SearchSinkWriter OpenWriter(duckdb::ClientContext& context,
                            const SearchSinkTable& table) {
  SearchSinkWriter writer{.layout = table.layout};
  if (!writer.layout) {
    SDB_PARK_ONCE_ON_FAILURE("search_insert_sink_before_config");
    writer.layout =
      ConnectionContext::Get(context).Transaction().Writes().LayoutToWrite(
        *table.store);
    SDB_PARK_ONCE_ON_FAILURE("search_insert_sink_after_config");
    if (table.parallel && IsParallelUnsafe(context, *writer.layout->Config())) {
      catalog::ThrowConcurrentUpdate();
    }
  }
  writer.trx =
    std::make_unique<irs::SegmentSession>(table.store->Session(*writer.layout));
  writer.sink = MakeTableSink(*writer.trx, *writer.layout, context);
  return writer;
}

void WriteRows(const SearchSinkTable& table, SearchSinkWriter& writer,
               BufferedRows buffered) {
  for (auto& chunk : buffered.rows->Chunks()) {
    WriteChunkToSearchSink(*writer.sink, chunk, table.column_ids);
  }
  writer.batches = std::move(buffered.batches);
}

void SealWriter(SearchSinkWriter& writer) {
  if (writer.sink) {
    writer.sink.reset();
    writer.flushed = writer.trx->Flush(true);
  }
}

void AddSegments(duckdb::ClientContext& context, const SearchSinkTable& table,
                 SearchSinkWriter& writer) {
  ConnectionContext::Get(context).Transaction().Writes().AddOwnSegments(
    context, table.store, std::move(writer.trx), writer.flushed,
    writer.layout->Holds(), !writer.batches.Empty());
}

void NoteBatches(const SearchSinkWriter& writer,
                 irs::TrackedVector<PlacedBatch>& batches) {
  if (writer.batches.Empty()) {
    return;
  }
  auto part = writer.batches.Parts().begin();
  uint64_t begin = 0;
  for (const auto& written : writer.flushed) {
    const auto end = begin + written.segment->Docs();
    for (auto row = begin; row != end;) {
      while (part->end <= row) {
        ++part;
      }
      const auto next = std::min(end, part->end);
      batches.push_back({
        .batch = part->batch,
        .offset = row - part->begin,
        .rows = {.segment = written.segment->Id(),
                 .row = row - begin,
                 .rows = next - row},
      });
      row = next;
    }
    begin = end;
  }
}

void HandOver(duckdb::ClientContext& context, SearchSinkTable& table,
              SearchSinkWriter& writer) {
  SealWriter(writer);
  {
    absl::MutexLock lock{&table.pool_mutex};
    NoteBatches(writer, table.batches);
    if (table.layout) {
      table.sealed.push_back(std::move(writer));
      return;
    }
  }
  AddSegments(context, table, writer);
}

void WriteOut(duckdb::ClientContext& context, SearchSinkTable& table,
              BufferedRows buffered) {
  auto writer = OpenWriter(context, table);
  WriteRows(table, writer, std::move(buffered));
  HandOver(context, table, writer);
}

void PlaceBatches(duckdb::ClientContext& context, const SearchSinkTable& table,
                  irs::TrackedVector<PlacedBatch> batches) {
  if (batches.empty()) {
    return;
  }
  absl::c_sort(batches, [](const PlacedBatch& lhs, const PlacedBatch& rhs) {
    return std::tie(lhs.batch, lhs.offset) < std::tie(rhs.batch, rhs.offset);
  });
  irs::TrackedVector<search::PlacedRows> rows;
  rows.reserve(batches.size());
  for (const auto& batch : batches) {
    rows.push_back(batch.rows);
  }
  ConnectionContext::Get(context).Transaction().Writes().PlaceRows(table.store,
                                                                   rows);
}

}  // namespace

std::string NamesOf(std::span<const PatchedColumn> columns) {
  return absl::StrJoin(columns, ", ",
                       [](std::string* out, const PatchedColumn& column) {
                         absl::StrAppend(out, column.name);
                       });
}

SearchSinkTable::SearchSinkTable(duckdb::ClientContext& context,
                                 const catalog::Object& table)
  : SearchSinkTable{std::static_pointer_cast<search::Store>(table.running),
                    table.As<catalog::TableDefinition>(), nullptr} {
  ConnectionContext::Get(context).Transaction().Writes().RegisterWriter(store,
                                                                        table);
}

SearchSinkTable::SearchSinkTable(std::shared_ptr<search::Store> written,
                                 const catalog::TableDefinition& definition,
                                 search::LayoutPtr written_layout)
  : store{std::move(written)},
    layout{std::move(written_layout)},
    buffer_bytes{store->InlineRowsMax()} {
  column_ids.reserve(definition.columns.size());
  types.reserve(definition.columns.size());
  for (const auto& column : RowColumns(definition)) {
    column_ids.emplace_back(column.storage);
    types.push_back(column.type);
  }
}

void SearchSinkRows::Append(duckdb::ClientContext& context,
                            SearchSinkTable& table, duckdb::DataChunk& rows,
                            duckdb::optional_idx batch) {
  if (!_writer.sink) {
    auto& [buffered, batches, bytes] = _buffered;
    const auto count = rows.size() + (buffered ? buffered->Count() : 0);
    const auto size = bytes + InlineBytes(rows);
    if (count <= STANDARD_VECTOR_SIZE && size <= table.buffer_bytes) {
      if (!buffered) {
        buffered = std::make_unique<duckdb::ColumnDataCollection>(
          duckdb::BufferManager::GetBufferManager(context), table.types);
      }
      buffered->Append(rows);
      batches.Add(batch, rows.size());
      bytes = size;
      return;
    }
    _writer = OpenWriter(context, table);
    if (buffered) {
      WriteRows(table, _writer, std::exchange(_buffered, {}));
    }
  }
  _writer.batches.Add(batch, rows.size());
  WriteChunkToSearchSink(*_writer.sink, rows, table.column_ids);
}

void SearchSinkRows::Seal() { SealWriter(_writer); }

void SearchSinkRows::Combine(duckdb::ClientContext& context,
                             SearchSinkTable& table) {
  if (_writer.trx) {
    HandOver(context, table, _writer);
    return;
  }
  if (!_buffered.rows) {
    return;
  }
  auto [rows, batches, bytes] = std::exchange(_buffered, {});
  BufferedRows full;
  {
    absl::MutexLock lock{&table.pool_mutex};
    auto& pool = table.pool;
    search::AppendRows(pool.rows, std::move(rows));
    pool.batches.Append(batches);
    pool.bytes += bytes;
    if (pool.bytes > table.buffer_bytes) {
      full = std::exchange(pool, {});
    }
  }
  if (full.rows) {
    WriteOut(context, table, std::move(full));
  }
}

void FinishSearchSink(duckdb::ClientContext& context, SearchSinkTable& table) {
  BufferedRows pool;
  bool beside_segments = false;
  {
    absl::MutexLock lock{&table.pool_mutex};
    pool = std::exchange(table.pool, {});
    beside_segments = !table.batches.empty();
  }
  if (pool.rows && beside_segments) {
    WriteOut(context, table, std::exchange(pool, {}));
  }
  irs::TrackedVector<SearchSinkWriter> sealed;
  irs::TrackedVector<PlacedBatch> batches;
  {
    absl::MutexLock lock{&table.pool_mutex};
    sealed = std::exchange(table.sealed, {});
    batches = std::exchange(table.batches, {});
  }
  for (auto& writer : sealed) {
    AddSegments(context, table, writer);
  }
  if (pool.rows) {
    SortByBatch(context, pool.batches, *pool.rows);
    ConnectionContext::Get(context).Transaction().Writes().AddInlineRows(
      context, table.store, table.column_ids, std::move(pool.rows), pool.bytes,
      table.buffer_bytes);
  }
  PlaceBatches(context, table, std::move(batches));
}

}  // namespace sdb::connector
