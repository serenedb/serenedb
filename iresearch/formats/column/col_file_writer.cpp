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

#include "iresearch/formats/column/col_file_writer.hpp"

#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <cstring>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <iterator>
#include <limits>
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr char kZeros[8]{};

void WriteOut(duckdb::BufferedFileWriter& out, const auto& chunks,
              size_t tail) {
  for (size_t i = 0; i != chunks.size(); ++i) {
    out.WriteData(chunks[i].data.get(), i + 1 == chunks.size()
                                          ? tail
                                          : ColFileWriter::kChunkSize);
  }
}

}  // namespace

ColFileWriter::ColFileWriter(Output out)
  : _out{std::move(out)}, _base{_out->Position()}, _end{_base} {}

uint64_t ColFileWriter::Position() {
  absl::MutexLock lock{&_mutex};
  return _end;
}

uint64_t ColFileWriter::Append(std::string_view bytes) {
  return Write(1, {&bytes, 1});
}

uint64_t ColFileWriter::AppendAligned(std::span<const std::string_view> parts) {
  return Write(8, parts);
}

uint64_t ColFileWriter::AppendString(std::string_view string) {
  SDB_ENSURE(string.size() <= std::numeric_limits<uint32_t>::max(),
             "string too long for overflow format");
  char length[sizeof(uint32_t)];
  absl::little_endian::Store32(length, static_cast<uint32_t>(string.size()));
  const std::string_view parts[] = {{length, sizeof(length)}, string};
  return Write(1, parts);
}

void ColFileWriter::Flush() {
  Drain();
  _out->Flush();
}

ColFileWriter::Output ColFileWriter::Finish() {
  Drain();
  return std::move(_out);
}

ColFileWriter::Finished ColFileWriter::Finish(
  absl::FunctionRef<void(duckdb::BinarySerializer&)> footer) {
  Drain();
  const auto length = format_utils::WriteFooter(*_out, footer);
  return {.out = std::move(_out), .footer = length};
}

void ColFileWriter::Drain() {
  const duckdb::TaskScheduler::BlockingScope blocking;
  std::vector<Chunk> rest;
  size_t tail = 0;
  uint64_t end = 0;
  {
    absl::MutexLock lock{&_mutex};
    _mutex.Await(absl::Condition(this, &ColFileWriter::Idle));
    end = _end;
    if (const auto used = (_end - _base + kChunkSize - 1) / kChunkSize) {
      tail = _end - _base - (used - 1) * kChunkSize;
      rest.assign(std::make_move_iterator(_chunks.begin()),
                  std::make_move_iterator(_chunks.begin() + used));
    }
    _chunks.clear();
    _base = _end;
    _queued = 0;
    _writing = true;
  }
  absl::Cleanup release = [this] {
    absl::MutexLock lock{&_mutex};
    _writing = false;
  };
  WriteOut(*_out, rest, tail);
  SDB_ASSERT(_out->Position() == end);
}

uint64_t ColFileWriter::Write(uint64_t alignment,
                              std::span<const std::string_view> parts) {
  uint64_t size = 0;
  for (const auto part : parts) {
    size += part.size();
  }
  uint64_t start = 0;
  uint64_t offset = 0;
  uint64_t first = 0;
  absl::InlinedVector<byte_type*, 4> chunks;
  {
    absl::MutexLock lock{&_mutex};
    if (!HasRoom()) {
      const duckdb::TaskScheduler::BlockingScope blocking;
      _mutex.Await(absl::Condition(this, &ColFileWriter::HasRoom));
    }
    start = _end;
    offset = start + (alignment - start % alignment) % alignment;
    const auto end = offset + size;
    if (end == start) {
      return offset;
    }
    const auto from = (start - _base) / kChunkSize;
    const auto to = (end - 1 - _base) / kChunkSize;
    while (_chunks.size() <= to) {
      _chunks.emplace_back(
        std::make_unique_for_overwrite<byte_type[]>(kChunkSize));
    }
    chunks.reserve(to - from + 1);
    for (auto i = from; i <= to; ++i) {
      chunks.push_back(_chunks[i].data.get());
      ++_chunks[i].copying;
    }
    first = _base + from * kChunkSize;
    _end = end;
    _queued += end - start;
    ++_copying;
  }
  size_t chunk = 0;
  size_t at = start - first;
  const auto put = [&](std::string_view bytes) {
    while (!bytes.empty()) {
      const auto n = std::min(bytes.size(), kChunkSize - at);
      std::memcpy(chunks[chunk] + at, bytes.data(), n);
      bytes.remove_prefix(n);
      at += n;
      if (at == kChunkSize) {
        ++chunk;
        at = 0;
      }
    }
  };
  put({kZeros, offset - start});
  for (const auto part : parts) {
    put(part);
  }
  std::vector<Chunk> batch;
  {
    absl::MutexLock lock{&_mutex};
    const auto from = (first - _base) / kChunkSize;
    for (size_t i = 0; i != chunks.size(); ++i) {
      --_chunks[from + i].copying;
    }
    --_copying;
    if (!_writing) {
      TakeReady(batch);
    }
  }
  if (batch.empty()) {
    return offset;
  }
  const duckdb::TaskScheduler::BlockingScope blocking;
  while (!batch.empty()) {
    absl::Cleanup release = [this] {
      absl::MutexLock lock{&_mutex};
      _writing = false;
    };
    SDB_PARK_ONCE_ON_FAILURE("irs::ColFileWriter::Write");
    WriteOut(*_out, batch, kChunkSize);
    std::move(release).Cancel();
    const auto written = batch.size() * kChunkSize;
    batch.clear();
    absl::MutexLock lock{&_mutex};
    _queued -= written;
    TakeReady(batch);
  }
  return offset;
}

void ColFileWriter::TakeReady(std::vector<Chunk>& batch) {
  SDB_ASSERT(batch.empty());
  while (!_chunks.empty() && _chunks.front().copying == 0 &&
         _end - _base >= kChunkSize) {
    batch.push_back(std::move(_chunks.front()));
    _chunks.pop_front();
    _base += kChunkSize;
  }
  _writing = !batch.empty();
}

bool ColFileWriter::HasRoom() const {
  return _queued < kMaxQueued || Idle();
}

bool ColFileWriter::Idle() const { return !_writing && _copying == 0; }

}  // namespace irs
