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

#include "iresearch/formats/column/file_writer.hpp"

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <cstring>
#include <exception>
#include <limits>
#include <new>
#include <utility>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"

namespace irs {
namespace {

constexpr uint64_t kLargePart = 4096;
constexpr char kZeros[encoding::kBlockAlign]{};

constexpr uint64_t AlignmentOf(uint64_t size) noexcept {
  return size < kLargePart ? 8 : sizeof(kZeros);
}

class WriteBytes {
 public:
  explicit WriteBytes(size_t pad, std::span<const std::string_view> parts)
    : _piece{kZeros, pad}, _rest{parts} {}

  std::string_view Peek() {
    Settle();
    return _piece;
  }

  void Skip(uint64_t n) {
    Consume(n, [](std::string_view) {});
  }

  void CopyTo(byte_type* to, uint64_t n) {
    Consume(n, [&](std::string_view piece) {
      std::memcpy(to, piece.data(), piece.size());
      to += piece.size();
    });
  }

 private:
  void Settle() {
    while (_piece.empty()) {
      SDB_ASSERT(!_rest.empty());
      _piece = _rest.front();
      _rest = _rest.subspan(1);
    }
  }

  void Consume(uint64_t n, auto&& visit) {
    while (n != 0) {
      Settle();
      const auto piece = _piece.substr(0, n);
      visit(piece);
      _piece.remove_prefix(piece.size());
      n -= piece.size();
    }
  }

  std::string_view _piece;
  std::span<const std::string_view> _rest;
};

void ForEachChunk(auto* chunk, size_t count, auto&& visit) {
  SDB_ASSERT(chunk && count != 0);
  visit(*chunk);
  while (--count != 0) {
    chunk = chunk->next.get();
    visit(*chunk);
  }
}

void CopyInto(auto* first, size_t count, size_t at, WriteBytes& bytes,
              uint64_t n) {
  ForEachChunk(first, count, [&](auto& chunk) {
    const auto size = std::min<uint64_t>(n, ColFileWriter::kChunkSize - at);
    bytes.CopyTo(chunk.bytes.data() + at, size);
    n -= size;
    at = 0;
  });
  SDB_ASSERT(n == 0);
}

void WriteRuns(duckdb::BufferedFileWriter& out, WriteBytes& bytes, uint64_t n) {
  while (n != 0) {
    const auto run = bytes.Peek().substr(0, n);
    out.WriteData(duckdb::const_data_ptr_cast(run.data()), run.size());
    bytes.Skip(run.size());
    n -= run.size();
  }
}

}  // namespace

ColFileWriter::Buffer& ColFileWriter::Queue::Push(
  std::unique_ptr<Buffer> buffer) noexcept {
  SDB_ASSERT(buffer && !buffer->next && buffer->copying == 0);
  auto& pushed = *buffer;
  (_tail ? _tail->next : _head) = std::move(buffer);
  _tail = &pushed;
  return pushed;
}

std::unique_ptr<ColFileWriter::Buffer> ColFileWriter::Queue::Pop() noexcept {
  auto front = std::move(_head);
  if (front) {
    _head = std::move(front->next);
    if (!_head) {
      _tail = nullptr;
    }
  }
  return front;
}

std::unique_ptr<ColFileWriter::Buffer> ColFileWriter::Acquire() {
  if (auto* spare = _spare.exchange(nullptr, std::memory_order_acquire)) {
    return std::unique_ptr<Buffer>{spare};
  }
  SDB_IF_FAILURE("irs::ColFileWriter::Allocate") { throw std::bad_alloc{}; }
  return std::make_unique_for_overwrite<Buffer>();
}

void ColFileWriter::Recycle(std::unique_ptr<Buffer> buffer) noexcept {
  Buffer* none = nullptr;
  if (_spare.compare_exchange_strong(none, buffer.get(),
                                     std::memory_order_release,
                                     std::memory_order_relaxed)) {
    buffer.release();
  }
}

uint64_t ColFileWriter::Append(std::string_view bytes) {
  return Write(false, {&bytes, 1});
}

uint64_t ColFileWriter::AppendString(std::string_view string) {
  SDB_ENSURE(string.size() <= std::numeric_limits<uint32_t>::max(),
             "string too long for overflow format");
  char length[sizeof(uint32_t)];
  absl::little_endian::Store32(length, static_cast<uint32_t>(string.size()));
  const std::string_view parts[] = {{length, sizeof(length)}, string};
  return Write(false, parts);
}

ColFileWriter::Output ColFileWriter::Finish() {
  std::unique_ptr<Buffer> open;
  uint64_t end = 0;
  uint64_t tail = 0;
  {
    absl::MutexLock lock{&_mutex};
    ThrowIfFailed();
    SDB_ASSERT(Settled());
    end = _end;
    tail = _end - _base;
    open = _chunks.Pop();
    _base = _end;
    _queued = 0;
    _writing = true;
  }
  if (tail != 0) {
    Out().WriteData(open->bytes.data(), tail);
  }
  SDB_ASSERT(_out ? _out->Position() == end : end == 0);
  if (_out) {
    static_assert(encoding::kReadSlack <= sizeof(kZeros));
    _out->WriteData(duckdb::const_data_ptr_cast(kZeros), encoding::kReadSlack);
  }
  delete _spare.exchange(nullptr, std::memory_order_acquire);
  return std::move(_out);
}

duckdb::BufferedFileWriter& ColFileWriter::Out() {
  if (!_out) [[unlikely]] {
    _out = _open();
    SDB_ASSERT(_out->Position() == 0);
  }
  return *_out;
}

uint64_t ColFileWriter::Write(bool align,
                              std::span<const std::string_view> parts) {
  uint64_t size = 0;
  for (const auto part : parts) {
    size += part.size();
  }
  uint64_t start = 0;
  uint64_t offset = 0;
  uint64_t end = 0;
  uint64_t base = 0;
  uint64_t aligned = 0;
  uint64_t at = 0;
  bool direct = false;
  std::unique_ptr<Buffer> head;
  byte_type* tail = nullptr;
  Buffer* first = nullptr;
  size_t count = 0;
  Queue batch;
  {
    absl::MutexLock lock{&_mutex};
    try {
      duckdb::TaskScheduler::Await(_mutex, [this] ABSL_EXCLUSIVE_LOCKS_REQUIRED(
                                             _mutex) { return HasRoom(); });
      ThrowIfFailed();
      start = _end;
      offset = align ? duckdb::AlignValue(start, AlignmentOf(size)) : start;
      end = offset + size;
      if (end == start) {
        return offset;
      }
      base = _base;
      if (Idle() && end - _base >= kChunkSize) {
        SDB_ASSERT(Settled());
        head = _chunks.Pop();
        aligned = _base + (end - _base) / kChunkSize * kChunkSize;
        _base = aligned;
        _end = end;
        _queued = end - aligned;
        if (end != aligned) {
          tail = _chunks.Push(Acquire()).bytes.data();
        }
        _writing = true;
        direct = true;
      } else {
        at = (start - _base) % kChunkSize;
        count = (at + (end - start) + kChunkSize - 1) / kChunkSize;
        first = at != 0 ? &_chunks.Back() : &_chunks.Push(Acquire());
        for (size_t i = 1; i != count; ++i) {
          _chunks.Push(Acquire());
        }
        ForEachChunk(first, count, [](Buffer& chunk) { ++chunk.copying; });
        _end = end;
        _queued += end - start;
        ++_copying;
      }
    } catch (...) {
      Fail(std::current_exception());
      throw;
    }
  }
  try {
    WriteBytes bytes{offset - start, parts};
    if (first) {
      CopyInto(first, count, at, bytes, end - start);
      absl::MutexLock lock{&_mutex};
      ForEachChunk(first, count, [](Buffer& chunk) { --chunk.copying; });
      --_copying;
      ThrowIfFailed();
      if (!_writing) {
        TakeReady(batch);
      }
    }
    const auto head_size = head ? base + kChunkSize - start : 0;
    if (direct) {
      if (head) {
        bytes.CopyTo(head->bytes.data() + (start - base), head_size);
      }
    } else if (batch.Empty()) {
      return offset;
    }
    const duckdb::TaskScheduler::BlockingScope blocking;
    if (direct) {
      SDB_PARK_ONCE_ON_FAILURE("irs::ColFileWriter::Write");
      auto& out = Out();
      SDB_ASSERT(out.Position() == base);
      if (head) {
        out.WriteData(head->bytes.data(), kChunkSize);
      }
      WriteRuns(out, bytes, aligned - start - head_size);
      out.Flush();
      SDB_ASSERT(out.Position() == aligned);
      if (tail) {
        bytes.CopyTo(tail, end - aligned);
      }
      Recycle(std::move(head));
      absl::MutexLock lock{&_mutex};
      TakeReady(batch);
    }
    while (!batch.Empty()) {
      SDB_PARK_ONCE_ON_FAILURE("irs::ColFileWriter::Write");
      auto& out = Out();
      uint64_t written = 0;
      while (auto chunk = batch.Pop()) {
        out.WriteData(chunk->bytes.data(), kChunkSize);
        written += kChunkSize;
        Recycle(std::move(chunk));
      }
      absl::MutexLock lock{&_mutex};
      _queued -= written;
      TakeReady(batch);
    }
  } catch (...) {
    absl::MutexLock lock{&_mutex};
    Fail(std::current_exception());
    throw;
  }
  return offset;
}

void ColFileWriter::TakeReady(Queue& batch) {
  SDB_ASSERT(batch.Empty());
  while (!_error && !_chunks.Empty() && _chunks.Front().copying == 0 &&
         _end - _base >= kChunkSize) {
    batch.Push(_chunks.Pop());
    _base += kChunkSize;
  }
  _writing = !batch.Empty();
}

void ColFileWriter::Fail(std::exception_ptr error) noexcept {
  if (!_error) {
    _error = std::move(error);
  }
}

void ColFileWriter::ThrowIfFailed() const {
  if (_error) [[unlikely]] {
    std::rethrow_exception(_error);
  }
}

bool ColFileWriter::HasRoom() const { return _error || _queued < kMaxQueued; }

bool ColFileWriter::Idle() const { return !_writing && _copying == 0; }

bool ColFileWriter::Settled() const {
  return Idle() && _queued == _end - _base && _end - _base < kChunkSize &&
         _chunks.Empty() == (_end == _base) &&
         (_chunks.Empty() || !_chunks.Front().next);
}

}  // namespace irs
