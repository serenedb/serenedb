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
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <cstring>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <exception>
#include <limits>
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr char kZeros[8]{};
constexpr size_t kLockedCopyMax = size_t{4} << 10;

class WriteBytes {
 public:
  explicit WriteBytes(size_t pad, std::span<const std::string_view> parts)
    : _pad{pad}, _parts{parts} {}

  void ForEach(uint64_t from, uint64_t to, auto&& visit) const {
    uint64_t at = 0;
    const auto piece = [&](std::string_view bytes) {
      const auto begin = std::max(from, at);
      const auto end = std::min(to, at + bytes.size());
      if (begin < end) {
        visit(bytes.substr(begin - at, end - begin));
      }
      at += bytes.size();
    };
    piece({kZeros, _pad});
    for (const auto part : _parts) {
      if (at >= to) {
        break;
      }
      piece(part);
    }
  }

  std::string_view Run(uint64_t from, uint64_t to) const {
    std::string_view run;
    ForEach(from, to, [&](std::string_view piece) {
      if (run.empty()) {
        run = piece;
      }
    });
    return run;
  }

 private:
  size_t _pad;
  std::span<const std::string_view> _parts;
};

void CopyInto(std::span<byte_type* const> chunks, size_t at,
              const WriteBytes& bytes, uint64_t from, uint64_t to) {
  size_t chunk = 0;
  bytes.ForEach(from, to, [&](std::string_view piece) {
    while (!piece.empty()) {
      const auto n = std::min(piece.size(), ColFileWriter::kChunkSize - at);
      std::memcpy(chunks[chunk] + at, piece.data(), n);
      piece.remove_prefix(n);
      at += n;
      if (at == ColFileWriter::kChunkSize) {
        ++chunk;
        at = 0;
      }
    }
  });
}

void WriteChunks(duckdb::BufferedFileWriter& out, const WriteBytes& bytes,
                 uint64_t from, uint64_t to, auto&& staging) {
  constexpr auto kChunk = ColFileWriter::kChunkSize;
  SDB_ASSERT((to - from) % kChunk == 0);
  while (from != to) {
    const auto run = bytes.Run(from, to);
    if (const auto whole = run.size() / kChunk * kChunk) {
      out.WriteData(duckdb::const_data_ptr_cast(run.data()), whole);
      from += whole;
      continue;
    }
    byte_type* const chunk = staging();
    CopyInto({&chunk, 1}, 0, bytes, from, from + kChunk);
    out.WriteData(chunk, kChunk);
    from += kChunk;
  }
}

}  // namespace

ColFileWriter::ColFileWriter(Output out)
  : _out{std::move(out)}, _base{_out->Position()}, _end{_base} {}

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

ColFileWriter::Finished ColFileWriter::Finish(
  absl::FunctionRef<void(duckdb::BinarySerializer&)> footer) {
  Pool::ptr open;
  uint64_t end = 0;
  uint64_t tail = 0;
  {
    absl::MutexLock lock{&_mutex};
    if (!Idle()) {
      const duckdb::TaskScheduler::BlockingScope blocking;
      _mutex.Await(absl::Condition(this, &ColFileWriter::Idle));
    }
    ThrowIfFailed();
    SDB_ASSERT(Settled());
    end = _end;
    tail = _end - _base;
    if (!_chunks.empty()) {
      open = std::move(_chunks.front().data);
      _chunks.pop_front();
    }
    _base = _end;
    _queued = 0;
    _writing = true;
  }
  if (open) {
    _out->WriteData(open->bytes.data(), tail);
  }
  SDB_ASSERT(_out->Position() == end);
  open.reset();
  _pool.clear();
  const auto length = format_utils::WriteFooter(*_out, footer);
  return {.out = std::move(_out), .footer = length};
}

uint64_t ColFileWriter::Write(uint64_t alignment,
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
  uint64_t first = 0;
  bool direct = false;
  Pool::ptr head;
  byte_type* tail = nullptr;
  absl::InlinedVector<byte_type*, 4> chunks;
  std::vector<Chunk> batch;
  {
    absl::MutexLock lock{&_mutex};
    if (!HasRoom()) {
      const duckdb::TaskScheduler::BlockingScope blocking;
      _mutex.Await(absl::Condition(this, &ColFileWriter::HasRoom));
    }
    ThrowIfFailed();
    start = _end;
    offset = start + (alignment - start % alignment) % alignment;
    end = offset + size;
    if (end == start) {
      return offset;
    }
    base = _base;
    const auto from = (start - _base) / kChunkSize;
    const auto to = (end - 1 - _base) / kChunkSize;
    if (Idle() && end - _base >= kChunkSize) {
      SDB_ASSERT(Settled());
      if (!_chunks.empty()) {
        head = std::move(_chunks.front().data);
        _chunks.pop_front();
      }
      aligned = _base + (end - _base) / kChunkSize * kChunkSize;
      _base = aligned;
      _end = end;
      _queued = end - aligned;
      if (end != aligned) {
        tail = _chunks.emplace_back(_pool.emplace()).data->bytes.data();
      }
      _writing = true;
      direct = true;
    } else if (from == to && end - start <= kLockedCopyMax) {
      while (_chunks.size() <= from) {
        _chunks.emplace_back(_pool.emplace());
      }
      byte_type* const chunk = _chunks[from].data->bytes.data();
      CopyInto({&chunk, 1}, start - _base - from * kChunkSize,
               WriteBytes{offset - start, parts}, 0, end - start);
      _end = end;
      _queued += end - start;
      if (!_writing) {
        TakeReady(batch);
      }
    } else {
      while (_chunks.size() <= to) {
        _chunks.emplace_back(_pool.emplace());
      }
      chunks.reserve(to - from + 1);
      for (auto i = from; i <= to; ++i) {
        chunks.push_back(_chunks[i].data->bytes.data());
        ++_chunks[i].copying;
      }
      first = _base + from * kChunkSize;
      _end = end;
      _queued += end - start;
      ++_copying;
    }
  }
  const WriteBytes bytes{offset - start, parts};
  if (!chunks.empty()) {
    CopyInto(chunks, start - first, bytes, 0, end - start);
    absl::MutexLock lock{&_mutex};
    const auto from = (first - _base) / kChunkSize;
    for (size_t i = 0; i != chunks.size(); ++i) {
      --_chunks[from + i].copying;
    }
    --_copying;
    ThrowIfFailed();
    if (!_writing) {
      TakeReady(batch);
    }
  }
  const auto head_size = head ? base + kChunkSize - start : 0;
  if (direct) {
    if (head) {
      byte_type* const chunk = head->bytes.data();
      CopyInto({&chunk, 1}, start - base, bytes, 0, head_size);
    }
    if (tail) {
      CopyInto({&tail, 1}, 0, bytes, aligned - start, end - start);
    }
  } else if (batch.empty()) {
    return offset;
  }
  const duckdb::TaskScheduler::BlockingScope blocking;
  if (direct) {
    try {
      SDB_PARK_ONCE_ON_FAILURE("irs::ColFileWriter::Write");
      SDB_ASSERT(_out->Position() == base);
      if (head) {
        _out->WriteData(head->bytes.data(), kChunkSize);
      }
      WriteChunks(*_out, bytes, head_size, aligned - start, [&] {
        if (!head) {
          head = _pool.emplace();
        }
        return head->bytes.data();
      });
    } catch (...) {
      Fail(std::current_exception());
      throw;
    }
    SDB_ASSERT(_out->Position() == aligned);
    head.reset();
    absl::MutexLock lock{&_mutex};
    TakeReady(batch);
  }
  while (!batch.empty()) {
    try {
      SDB_PARK_ONCE_ON_FAILURE("irs::ColFileWriter::Write");
      for (const auto& chunk : batch) {
        _out->WriteData(chunk.data->bytes.data(), kChunkSize);
      }
    } catch (...) {
      Fail(std::current_exception());
      throw;
    }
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

void ColFileWriter::Fail(std::exception_ptr error) noexcept {
  absl::MutexLock lock{&_mutex};
  _writing = false;
  _error = std::move(error);
}

void ColFileWriter::ThrowIfFailed() const {
  if (_error) [[unlikely]] {
    std::rethrow_exception(_error);
  }
}

bool ColFileWriter::HasRoom() const {
  return _error || _queued < kMaxQueued;
}

bool ColFileWriter::Idle() const { return !_writing && _copying == 0; }

bool ColFileWriter::Settled() const {
  return Idle() && _queued == _end - _base && _end - _base < kChunkSize &&
         _chunks.size() == size_t{_end != _base};
}

}  // namespace irs
