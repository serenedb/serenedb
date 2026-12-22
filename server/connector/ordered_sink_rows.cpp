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

#include "connector/ordered_sink_rows.h"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/vector_size.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/storage_info.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>
#include <limits>
#include <utility>

#include "search/search_table_changes.h"

namespace sdb::connector {
namespace {

constexpr uint64_t kPieceBytesMin = uint64_t{2} << 20;

uint64_t PieceBytes(duckdb::ClientContext& context,
                    const SearchSinkTable& table, uint64_t threads,
                    uint64_t least) {
  const auto memory =
    duckdb::BufferManager::GetBufferManager(context).GetOperatorMemoryLimit();
  return std::max(least, std::min<uint64_t>(table.store->Limits().memory / 2,
                                            memory / (8 * threads)));
}

}  // namespace

OrderedSinkRows::OrderedSinkRows(duckdb::ClientContext& context,
                                 SearchSinkTable& table)
  : _table{table},
    _threads{
      std::max<uint64_t>(1, duckdb::TaskScheduler::QueryThreads(context))},
    _least_bytes{std::max(table.buffer_bytes, kPieceBytesMin)},
    _piece_bytes{PieceBytes(context, table, _threads, _least_bytes)},
    _memory{context, _piece_bytes} {}

bool OrderedSinkRows::Blocks(duckdb::ClientContext& context,
                             OrderedBatch& batch,
                             const duckdb::SourcePartitionInfo& info,
                             const duckdb::InterruptState& interrupt) {
  const auto index = info.batch_index.GetIndex();
  const auto minimum = info.min_batch_index.GetIndex();
  _memory.UpdateMinBatchIndex(minimum);
  if (batch.index != info.batch_index) {
    if (batch.piece.writer.sink) {
      Close(std::move(batch.piece));
    }
    batch.index = info.batch_index;
    WriteFull(context, minimum);
  }
  while (!_memory.IsMinimumBatchIndex(index) && _memory.OutOfMemory(index)) {
    if (WriteReady(context, minimum, _least_bytes)) {
      continue;
    }
    absl::MutexLock lock{&_memory.lock};
    if (!_memory.IsMinimumBatchIndex(index) &&
        _memory.GetUnflushedMemory() >= _memory.AvailableMemory()) {
      return _memory.BlockTask(interrupt);
    }
  }
  return false;
}

void OrderedSinkRows::Append(duckdb::ClientContext& context,
                             OrderedBatch& batch, duckdb::DataChunk& rows) {
  auto& writer = batch.piece.writer;
  if (writer.sink) {
    WriteChunkToSearchSink(*writer.sink, rows, _table.column_ids,
                           _table.table_id, context);
    return;
  }
  if (!batch.rows) {
    batch.rows = std::make_unique<duckdb::ColumnDataCollection>(
      duckdb::BufferAllocator::Get(context), _table.types);
    batch.rows->InitializeAppend(batch.append);
  }
  batch.rows->Append(batch.append, rows);
  const auto bytes = batch.rows->AllocationSize();
  if (bytes == batch.bytes) {
    return;
  }
  _memory.IncreaseUnflushedMemory(bytes - batch.bytes);
  batch.bytes = bytes;
  if (bytes < _piece_bytes) {
    return;
  }
  const auto index = batch.index.GetIndex();
  {
    absl::MutexLock lock{&_mutex};
    _waiting.try_emplace(index);
  }
  batch.piece.place = {.batch = index};
  writer = OpenWriter(context, _table);
  WriteRows(context, _table, writer, *batch.rows, 0, batch.rows->Count());
  batch.rows.reset();
  Release(std::exchange(batch.bytes, 0));
}

void OrderedSinkRows::NextBatch(OrderedBatch& batch,
                                const duckdb::SourcePartitionInfo& info) {
  if (batch.index != info.batch_index) {
    Publish(batch);
  }
}

void OrderedSinkRows::UpdateMinimum(const duckdb::SourcePartitionInfo& info) {
  _memory.UpdateMinBatchIndex(info.min_batch_index.GetIndex());
}

void OrderedSinkRows::Combine(duckdb::ClientContext& context,
                              OrderedBatch& batch,
                              const duckdb::SourcePartitionInfo& info) {
  Publish(batch);
  UpdateMinimum(info);
  if (batch.piece.writer.sink) {
    Close(std::move(batch.piece));
  }
  while (WriteFull(context, info.min_batch_index.GetIndex())) {
  }
}

void OrderedSinkRows::Finish(duckdb::ClientContext& context,
                             search::Writes& writes) {
  if (AddInline(context, writes)) {
    return;
  }
  auto runs = CutRest();
  irs::On(context)(runs.size(),
                   [&](size_t i) { Write(context, std::move(runs[i])); });
  absl::MutexLock lock{&_mutex};
  absl::c_sort(_pieces, [](const OrderedPiece& lhs, const OrderedPiece& rhs) {
    return lhs.place < rhs.place;
  });
  for (auto& [place, writer, flushed] : _pieces) {
    writes.AddOwnSegments(context, _table.store, std::move(writer.trx), flushed,
                          writer.version);
  }
}

void OrderedSinkRows::Publish(OrderedBatch& batch) {
  if (!batch.rows) {
    return;
  }
  const auto index = batch.index.GetIndex();
  absl::MutexLock lock{&_mutex};
  SDB_ASSERT(index >= _ready_end);
  const auto [_, added] = _waiting.try_emplace(
    index, Waiting{.rows = std::move(batch.rows),
                   .bytes = std::exchange(batch.bytes, 0)});
  SDB_ENSURE(added, "two threads read batch ", index, " of an insert");
}

void OrderedSinkRows::Advance(duckdb::idx_t minimum) {
  if (minimum <= _ready_end) {
    return;
  }
  for (auto it = _waiting.lower_bound(_ready_end);
       it != _waiting.end() && it->first < minimum;) {
    auto& next = it->second;
    _ready_bytes += next.bytes;
    if (next.rows && next.rows->Count() < STANDARD_VECTOR_SIZE &&
        it != _waiting.begin()) {
      auto& previous = std::prev(it)->second;
      if (previous.rows && previous.rows->Count() < DEFAULT_ROW_GROUP_SIZE) {
        const auto before = previous.bytes + next.bytes;
        search::AppendRows(previous.rows, std::move(next.rows));
        previous.bytes = previous.rows->AllocationSize();
        _ready_bytes += previous.bytes - before;
        _memory.IncreaseUnflushedMemory(previous.bytes);
        _memory.ReduceUnflushedMemory(before);
        it = _waiting.erase(it);
        continue;
      }
    }
    ++it;
  }
  _ready_end = minimum;
}

OrderedSinkRows::Run OrderedSinkRows::TakeReady() {
  Run run;
  uint64_t bytes = 0;
  while (bytes < _piece_bytes && !_waiting.empty()) {
    const auto front = _waiting.begin();
    auto& [index, waiting] = *front;
    if (index >= _ready_end || (!waiting.rows && !run.parts.empty())) {
      break;
    }
    if (waiting.rows) {
      if (run.parts.empty()) {
        run.place = {.batch = index};
      }
      const auto rows = waiting.rows->Count();
      bytes += waiting.bytes;
      run.parts.push_back({
        .rows = std::move(waiting.rows),
        .end = rows,
        .bytes = waiting.bytes,
      });
    }
    _waiting.erase(front);
  }
  _ready_bytes -= bytes;
  return run;
}

bool OrderedSinkRows::AddInline(duckdb::ClientContext& context,
                                search::Writes& writes) {
  absl::MutexLock lock{&_mutex};
  if (!_pieces.empty()) {
    return false;
  }
  duckdb::idx_t count = 0;
  uint64_t bytes = 0;
  for (const auto& [_, waiting] : _waiting) {
    count += waiting.rows->Count();
    if (count > STANDARD_VECTOR_SIZE) {
      return false;
    }
    for (auto& chunk : waiting.rows->Chunks()) {
      bytes += chunk.GetDataSize();
    }
  }
  if (bytes > _table.buffer_bytes) {
    return false;
  }
  std::unique_ptr<duckdb::ColumnDataCollection> rows;
  for (auto& [_, waiting] : _waiting) {
    search::AppendRows(rows, std::move(waiting.rows));
  }
  if (rows) {
    writes.AddInlineRows(context, _table.store, _table.column_ids,
                         *_table.catalog, std::move(rows), bytes,
                         _table.buffer_bytes);
  }
  return true;
}

std::vector<OrderedSinkRows::Run> OrderedSinkRows::CutRest() {
  absl::MutexLock lock{&_mutex};
  uint64_t bytes = 0;
  for (const auto& [_, waiting] : _waiting) {
    bytes += waiting.bytes;
  }
  const auto count = std::clamp<uint64_t>(
    bytes / _least_bytes, 1, std::max(_threads, bytes / _piece_bytes));
  const auto share = bytes / count + 1;
  std::vector<Run> runs;
  uint64_t taken = share;
  for (auto& [index, waiting] : _waiting) {
    if (!waiting.rows) {
      taken = share;
      continue;
    }
    const std::shared_ptr<const duckdb::ColumnDataCollection> rows{
      std::move(waiting.rows)};
    const auto end = rows->Count();
    const auto vectors = 1 + (end - 1) / STANDARD_VECTOR_SIZE;
    const auto vector_bytes = waiting.bytes / vectors + 1;
    for (duckdb::idx_t vector = 0; vector < vectors;) {
      const auto row = vector * STANDARD_VECTOR_SIZE;
      if (taken >= share) {
        runs.push_back({.place = {.batch = index, .row = row}});
        taken = 0;
      }
      const auto fit = std::min<uint64_t>(
        1 + (share - taken - 1) / vector_bytes, vectors - vector);
      vector += fit;
      taken += fit * vector_bytes;
      runs.back().parts.push_back({
        .rows = rows,
        .begin = row,
        .end = std::min<duckdb::idx_t>(end, vector * STANDARD_VECTOR_SIZE),
      });
    }
  }
  _waiting.clear();
  return runs;
}

bool OrderedSinkRows::WriteFull(duckdb::ClientContext& context,
                                duckdb::idx_t minimum) {
  const bool enough =
    _memory.GetUnflushedMemory() >= _threads * _piece_bytes;
  return WriteReady(
    context, minimum,
    enough ? _piece_bytes : std::numeric_limits<uint64_t>::max());
}

bool OrderedSinkRows::WriteReady(duckdb::ClientContext& context,
                                 duckdb::idx_t minimum, uint64_t least) {
  Run run;
  {
    absl::MutexLock lock{&_mutex};
    Advance(minimum);
    if (_ready_bytes < least) {
      return false;
    }
    run = TakeReady();
  }
  Write(context, std::move(run));
  return true;
}

void OrderedSinkRows::Write(duckdb::ClientContext& context, Run&& run) {
  SDB_ASSERT(!run.parts.empty());
  OrderedPiece piece{.place = run.place, .writer = OpenWriter(context, _table)};
  for (auto& part : run.parts) {
    context.InterruptCheck();
    WriteRows(context, _table, piece.writer, *part.rows, part.begin, part.end);
    part.rows.reset();
    Release(part.bytes);
  }
  Close(std::move(piece));
}

void OrderedSinkRows::Close(OrderedPiece&& piece) {
  piece.writer.sink.reset();
  piece.flushed = piece.writer.trx->Flush(true);
  absl::MutexLock lock{&_mutex};
  _pieces.push_back(std::move(piece));
}

void OrderedSinkRows::Release(uint64_t bytes) {
  if (bytes == 0) {
    return;
  }
  _memory.ReduceUnflushedMemory(bytes);
  absl::MutexLock lock{&_memory.lock};
  _memory.UnblockTasks();
}

}  // namespace sdb::connector
