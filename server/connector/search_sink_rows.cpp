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

#include "connector/search_sink_rows.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <utility>

#include "catalog/definition.hpp"
#include "catalog/transaction.hpp"
#include "connector/table_columns.hpp"
#include "search/search_table_changes.hpp"

namespace sdb::connector {
namespace {

SearchSinkWriter OpenWriter(duckdb::ClientContext& context,
                            const SearchSinkTable& table) {
  SearchSinkWriter writer{.layout = table.layout};
  if (!writer.layout) {
    SDB_PARK_ONCE_ON_FAILURE("search_insert_sink_before_config");
    writer.layout = context.Transaction().Writes().LayoutToWrite(*table.store);
    SDB_PARK_ONCE_ON_FAILURE("search_insert_sink_after_config");
  }
  writer.trx =
    std::make_unique<irs::SegmentSession>(table.store->Session(*writer.layout));
  writer.sink = MakeTableSink(*writer.trx, *writer.layout, context);
  return writer;
}

void WriteRows(const SearchSinkTable& table, SearchSinkWriter& writer,
               duckdb::ColumnDataCollection& rows) {
  for (auto& chunk : rows.Chunks()) {
    WriteChunkToSearchSink(*writer.sink, chunk, table.column_ids);
  }
}

void SealWriter(SearchSinkWriter& writer) {
  if (writer.sink) {
    writer.sink.reset();
    writer.flushed = writer.trx->Flush(true);
  }
}

void AddSegments(duckdb::ClientContext& context, const SearchSinkTable& table,
                 SearchSinkWriter& writer) {
  context.Transaction().Writes().AddOwnSegments(
    table.store, std::move(writer.trx), writer.flushed, writer.layout->Holds());
}

void HandOver(duckdb::ClientContext& context, SearchSinkTable& table,
              SearchSinkWriter& writer) {
  SealWriter(writer);
  if (!table.layout) {
    AddSegments(context, table, writer);
    return;
  }
  absl::MutexLock lock{&table.pool_mutex};
  table.sealed.push_back(std::move(writer));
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
  context.Transaction().Writes().RegisterWriter(store, table);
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
                            SearchSinkTable& table, duckdb::DataChunk& rows) {
  if (_writer.sink) {
    WriteChunkToSearchSink(*_writer.sink, rows, table.column_ids);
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
  WriteRows(table, _writer, *_rows);
  _rows.reset();
  _bytes = 0;
}

void SearchSinkRows::Seal() { SealWriter(_writer); }

void SearchSinkRows::Combine(duckdb::ClientContext& context,
                             SearchSinkTable& table) {
  if (_writer.trx) {
    HandOver(context, table, _writer);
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
    WriteRows(table, writer, *full);
    HandOver(context, table, writer);
  }
}

void FinishSearchSink(duckdb::ClientContext& context, SearchSinkTable& table) {
  absl::MutexLock lock{&table.pool_mutex};
  for (auto& writer : table.sealed) {
    AddSegments(context, table, writer);
  }
  table.sealed.clear();
  if (table.pool) {
    context.Transaction().Writes().AddInlineRows(
      context, table.store, table.column_ids, std::move(table.pool),
      std::exchange(table.pool_bytes, 0), table.buffer_bytes);
  }
}

}  // namespace sdb::connector
