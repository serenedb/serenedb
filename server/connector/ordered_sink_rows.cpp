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
#include <iresearch/formats/column/merge.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>
#include <utility>

#include "connector/search_table_backfill.h"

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

bool HasIndex(const catalog::InvertedIndexConfig& config) noexcept {
  return !config.keys.empty() || !config.constraint_keys.empty();
}

SegmentRows AllRows(const irs::WrittenSegment& written) {
  return {.segment = written.View(), .end = written.segment->Docs()};
}

}  // namespace

OrderedSinkRows::OrderedSinkRows(duckdb::ClientContext& context,
                                 SearchSinkTable& table)
  : _table{table},
    _threads{
      std::max<uint64_t>(1, duckdb::TaskScheduler::QueryThreads(context))},
    _least_bytes{std::max(table.buffer_bytes, kPieceBytesMin)},
    _piece_bytes{PieceBytes(context, table, _threads, _least_bytes)},
    _row_group_rows{table.store->RowGroupSize()},
    _indexed{HasIndex(*table.store->Config())},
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
    WriteReady(context, minimum, /*urgent=*/false);
  }
  while (!_memory.IsMinimumBatchIndex(index) && _memory.OutOfMemory(index)) {
    if (WriteReady(context, minimum, /*urgent=*/true)) {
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
  batch.rows += rows.size();
  if (batch.piece.writer.sink) {
    WriteChunk(context, _table, batch.piece.writer, rows);
    return;
  }
  if (!batch.encodes) {
    if (Keep(context, batch, rows)) {
      return;
    }
    StartEncoding(context, batch);
  }
  WriteChunk(context, _table, batch.encoder, rows);
  if (batch.encoder.trx->Writer()->WrittenColumnBytes() >= _piece_bytes) {
    WriteAlone(context, batch);
  }
}

bool OrderedSinkRows::Keep(duckdb::ClientContext& context, OrderedBatch& batch,
                           duckdb::DataChunk& rows) {
  auto& allocator = duckdb::BufferAllocator::Get(context);
  if (!batch.raw && batch.first.size() + rows.size() <= STANDARD_VECTOR_SIZE) {
    if (batch.first.ColumnCount() == 0) {
      batch.first.Initialize(allocator, _table.types, rows.size());
    }
    batch.first.Append(rows, duckdb::VectorAppendMode::ALLOW_RESIZE);
    return true;
  }
  if (!batch.small || batch.rows >= _row_group_rows / 2) {
    return false;
  }
  if (!batch.raw) {
    batch.raw =
      std::make_unique<duckdb::ColumnDataCollection>(allocator, _table.types);
    batch.raw->InitializeAppend(batch.append);
    batch.raw->Append(batch.append, batch.first);
    batch.first.Reset();
  }
  batch.raw->Append(batch.append, rows);
  const auto bytes = batch.raw->AllocationSize();
  _memory.IncreaseUnflushedMemory(bytes - batch.raw_bytes);
  batch.raw_bytes = bytes;
  return true;
}

void OrderedSinkRows::StartEncoding(duckdb::ClientContext& context,
                                    OrderedBatch& batch) {
  batch.encodes = true;
  if (!batch.encoder.sink) {
    batch.encoder = OpenWriter(context, _table, /*waits=*/true);
  }
  if (!batch.raw) {
    WriteChunk(context, _table, batch.encoder, batch.first);
    batch.first.Reset();
    return;
  }
  const std::shared_ptr<const duckdb::ColumnDataCollection> raw{
    std::move(batch.raw)};
  WriteRows(context, _table, batch.encoder, *raw, 0, raw->Count(), raw);
  Release(std::exchange(batch.raw_bytes, 0));
}

void OrderedSinkRows::WriteAlone(duckdb::ClientContext& context,
                                 OrderedBatch& batch) {
  batch.encodes = false;
  batch.piece.place = {.batch = batch.index.GetIndex()};
  batch.piece.writer = OpenWriter(context, _table);
  {
    absl::MutexLock lock{&_mutex};
    _waiting.try_emplace(batch.piece.place);
  }
  const auto encoded = _table.store->TakeWaiting(*batch.encoder.trx);
  std::vector<SegmentRows> rows;
  rows.reserve(encoded.size());
  absl::c_transform(encoded, std::back_inserter(rows), AllRows);
  TakeOverRows(context, _table, batch.piece.writer, rows);
}

void OrderedSinkRows::NextBatch(duckdb::ClientContext& context,
                                OrderedBatch& batch,
                                const duckdb::SourcePartitionInfo& info) {
  if (batch.index != info.batch_index) {
    Publish(context, batch);
  }
}

void OrderedSinkRows::UpdateMinimum(const duckdb::SourcePartitionInfo& info) {
  _memory.UpdateMinBatchIndex(info.min_batch_index.GetIndex());
}

void OrderedSinkRows::Combine(duckdb::ClientContext& context,
                              OrderedBatch& batch,
                              const duckdb::SourcePartitionInfo& info) {
  Publish(context, batch);
  batch.encoder = {};
  UpdateMinimum(info);
  if (batch.piece.writer.sink) {
    Close(std::move(batch.piece));
  }
  while (WriteReady(context, info.min_batch_index.GetIndex(),
                    /*urgent=*/false)) {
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

std::vector<OrderedSinkRows::Part> OrderedSinkRows::TakeRows(
  duckdb::ClientContext& context, OrderedBatch& batch) {
  std::vector<Part> parts;
  if (batch.encodes) {
    for (auto& encoded : _table.store->TakeWaiting(*batch.encoder.trx)) {
      const duckdb::idx_t docs = encoded.segment->Docs();
      const auto bytes = encoded.segment->Bytes();
      const auto weight = Weight(encoded);
      _memory.IncreaseUnflushedMemory(bytes);
      parts.push_back({
        .encoded = std::move(encoded),
        .end = docs,
        .bytes = bytes,
        .weight = weight,
      });
    }
  } else if (batch.raw) {
    const auto bytes = std::exchange(batch.raw_bytes, 0);
    const auto rows = batch.raw->Count();
    parts.push_back({
      .raw = std::move(batch.raw),
      .end = rows,
      .bytes = bytes,
      .weight = bytes,
    });
  } else if (const auto rows = batch.first.size(); rows != 0) {
    auto few = std::make_shared<duckdb::DataChunk>();
    if (rows >= batch.first.GetCapacity() / 2) {
      few->Move(batch.first);
    } else {
      few->Initialize(duckdb::BufferAllocator::Get(context), _table.types,
                      rows);
      few->Append(batch.first);
      batch.first.Reset();
    }
    const auto bytes = few->GetAllocationSize();
    _memory.IncreaseUnflushedMemory(bytes);
    parts.push_back({
      .few = std::move(few),
      .end = rows,
      .bytes = bytes,
      .weight = bytes,
    });
  }
  return parts;
}

void OrderedSinkRows::Publish(duckdb::ClientContext& context,
                              OrderedBatch& batch) {
  if (batch.rows == 0) {
    return;
  }
  auto parts = TakeRows(context, batch);
  batch.small = batch.rows < _row_group_rows / 2;
  batch.encodes = false;
  batch.rows = 0;
  RowPlace place{.batch = batch.index.GetIndex()};
  absl::MutexLock lock{&_mutex};
  SDB_ASSERT(place.batch >= _ready_end);
  for (auto& part : parts) {
    const auto rows = part.end;
    _waiting_weight += part.weight;
    _raw_parts += part.encoded.segment ? 0 : 1;
    const bool added = _waiting.try_emplace(place, std::move(part)).second;
    SDB_ENSURE(added, "two threads read batch ", place.batch, " of an insert");
    place.row += rows;
  }
}

uint64_t OrderedSinkRows::Weight(const irs::WrittenSegment& encoded) const {
  if (!_indexed) {
    return encoded.segment->Bytes();
  }
  const auto view = encoded.View();
  return absl::c_accumulate(_table.column_ids, uint64_t{0},
                            [&](uint64_t bytes, ColumnId column) {
                              return bytes + irs::DecodedEstimate(view, column);
                            });
}

void OrderedSinkRows::Advance(duckdb::idx_t minimum) {
  if (minimum <= _ready_end) {
    return;
  }
  for (auto it = _waiting.lower_bound(RowPlace{.batch = _ready_end});
       it != _waiting.end() && it->first.batch < minimum; ++it) {
    _ready_weight += it->second.weight;
  }
  _ready_end = minimum;
}

OrderedSinkRows::Run OrderedSinkRows::TakeReady() {
  Run run;
  for (uint64_t weight = 0; weight < _piece_bytes && !_waiting.empty();) {
    const auto front = _waiting.begin();
    auto& [place, part] = *front;
    const bool alone = part.end == 0;
    if (place.batch >= _ready_end || (alone && !run.parts.empty())) {
      break;
    }
    if (!alone) {
      if (run.parts.empty()) {
        run.place = place;
      }
      weight += part.weight;
      _ready_weight -= part.weight;
      _waiting_weight -= part.weight;
      _raw_parts -= part.encoded.segment ? 0 : 1;
      run.bytes += part.bytes;
      run.parts.push_back(std::move(part));
    }
    _waiting.erase(front);
  }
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
  for (const auto& [_, part] : _waiting) {
    if (!part.few) {
      return false;
    }
    count += part.end;
    bytes += part.few->GetDataSize();
    if (!_table.Inlines(count, bytes)) {
      return false;
    }
  }
  if (count == 0) {
    return true;
  }
  auto rows = std::make_unique<duckdb::ColumnDataCollection>(
    duckdb::BufferManager::GetBufferManager(context), _table.types);
  for (const auto& [_, part] : _waiting) {
    rows->Append(*part.few);
  }
  writes.AddInlineRows(context, _table.store, _table.column_ids,
                       *_table.catalog, std::move(rows), bytes,
                       _table.buffer_bytes);
  return true;
}

std::vector<OrderedSinkRows::Run> OrderedSinkRows::CutRest() {
  absl::MutexLock lock{&_mutex};
  const auto count =
    std::clamp<uint64_t>(_waiting_weight / _least_bytes, 1,
                         std::max(_threads, _waiting_weight / _piece_bytes));
  const auto share = _waiting_weight / count + 1;
  std::vector<Run> runs;
  uint64_t taken = share;
  for (const auto& [place, part] : _waiting) {
    if (part.end == 0) {
      taken = share;
      continue;
    }
    const auto step = [&] -> duckdb::idx_t {
      if (part.few) {
        return part.end;
      }
      return part.raw || _indexed ? STANDARD_VECTOR_SIZE : _row_group_rows;
    }();
    const auto steps = 1 + (part.end - 1) / step;
    const auto step_weight = part.weight / steps + 1;
    for (duckdb::idx_t at = 0; at < steps;) {
      const auto row = at * step;
      if (taken >= share) {
        runs.push_back(
          {.place = {.batch = place.batch, .row = place.row + row}});
        taken = 0;
      }
      const auto fit =
        std::min<uint64_t>(1 + (share - taken - 1) / step_weight, steps - at);
      at += fit;
      taken += fit * step_weight;
      auto& cut = runs.back().parts.emplace_back(part);
      cut.begin = row;
      cut.end = std::min(part.end, at * step);
    }
  }
  _waiting.clear();
  return runs;
}

bool OrderedSinkRows::WriteReady(duckdb::ClientContext& context,
                                 duckdb::idx_t minimum, bool urgent) {
  Run run;
  {
    absl::MutexLock lock{&_mutex};
    Advance(minimum);
    const bool light = !_indexed && _raw_parts == 0;
    const bool enough =
      urgent ? _ready_weight >= _least_bytes
             : _ready_weight >= _piece_bytes &&
                 (light || _waiting_weight >= _threads * _piece_bytes);
    if (!enough) {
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
  std::vector<SegmentRows> encoded;
  const auto take_over = [&] {
    if (!encoded.empty()) {
      TakeOverRows(context, _table, piece.writer, encoded);
      encoded.clear();
    }
  };
  for (auto& part : run.parts) {
    context.InterruptCheck();
    if (part.encoded.segment) {
      encoded.push_back({
        .segment = part.encoded.View(),
        .begin = part.begin,
        .end = part.end,
      });
      continue;
    }
    take_over();
    if (part.few) {
      WriteChunk(context, _table, piece.writer, *part.few);
      part.few.reset();
    } else {
      WriteRows(context, _table, piece.writer, *part.raw, part.begin, part.end,
                part.raw);
      part.raw.reset();
    }
  }
  take_over();
  Close(std::move(piece));
  Release(run.bytes);
}

void OrderedSinkRows::Close(OrderedPiece&& piece) {
  piece.flushed = piece.writer.Seal();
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
