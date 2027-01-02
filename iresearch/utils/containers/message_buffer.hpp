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

#include <atomic>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <new>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/d_assert.hpp"

namespace duckdb::message {

inline constexpr size_t kChunkPadding = 64;

class Chunk {
 public:
  static Chunk* Create(size_t capacity) {
    D_ASSERT(capacity != 0);
    auto* memory = ::operator new(sizeof(Chunk) + capacity + kChunkPadding);
    auto* chunk = new (memory) Chunk(capacity);
    std::memset(chunk->WritableData() + capacity, 0, kChunkPadding);
    return chunk;
  }

  static void Destroy(Chunk* chunk) noexcept {
    if (!chunk) {
      return;
    }
    const size_t bytes = sizeof(Chunk) + chunk->_capacity + kChunkPadding;
    chunk->~Chunk();
    ::operator delete(static_cast<void*>(chunk), bytes);
  }

  Chunk* AppendChunk(Chunk* chunk) {
    D_ASSERT(!_next);
    return _next = chunk;
  }

  void SetBegin(size_t begin) {
    D_ASSERT(begin <= _capacity);
    _begin = begin;
  }

  size_t GetBegin() const { return _begin; }
  size_t GetEnd() const { return _end; }

  void AdjustEnd(size_t size) {
    _end += size;
    D_ASSERT(_end <= _capacity);
  }

  void SetEnd(size_t end) {
    D_ASSERT(end <= _capacity);
    _end = end;
  }

  Chunk* DetachNext() {
    auto* next = _next;
    _next = nullptr;
    return next;
  }

  void Reset() noexcept {
    _begin = 0;
    _end = 0;
  }

  size_t FreeSpace() const { return _capacity - _end; }
  size_t Capacity() const { return _capacity; }
  size_t Size() const { return _end - _begin; }
  Chunk* Next() const { return _next; }

  std::span<const uint8_t> Data(size_t begin, size_t end) const {
    return {Bytes() + begin, end - begin};
  }
  uint8_t* WritableData() { return reinterpret_cast<uint8_t*>(this + 1); }

 private:
  explicit Chunk(size_t capacity) : _capacity{capacity} {}
  const uint8_t* Bytes() const {
    return reinterpret_cast<const uint8_t*>(this + 1);
  }

  size_t _begin{0};
  size_t _end{0};
  size_t _capacity;
  Chunk* _next{nullptr};
};

struct BufferOffset {
  const Chunk* chunk = nullptr;
  size_t in_chunk = 0;

  bool operator==(const BufferOffset& other) const = default;

  explicit operator bool() const { return chunk; }
};

struct ReadCursor {
  BufferOffset at;
  size_t left = 0;
  size_t consumed = 0;
};

inline std::string_view AsChars(std::span<const uint8_t> bytes) {
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

class SequenceView {
 public:
  SequenceView() = default;
  SequenceView(BufferOffset begin, BufferOffset end)
    : _begin{begin}, _end{end} {}

  bool Empty() const { return _begin == _end; }

  class ConstIterator {
   public:
    using value_type = std::span<const uint8_t>;
    using difference_type = std::ptrdiff_t;
    using pointer = value_type*;
    using reference = value_type;
    using iterator_category = std::forward_iterator_tag;

    ConstIterator(BufferOffset it, BufferOffset end) : _it{it}, _end{end} {}

    ConstIterator& operator++() {
      D_ASSERT(_it != _end);
      if (_it.chunk == _end.chunk) {
        _it = _end;
      } else {
        auto* next = _it.chunk->Next();
        _it = {next, next->GetBegin()};
      }
      return *this;
    }
    ConstIterator operator++(int) {
      auto it = *this;
      ++(*this);
      return it;
    }
    value_type operator*() const {
      D_ASSERT(_it != _end);
      return _it.chunk->Data(_it.in_chunk, _it.chunk != _end.chunk
                                             ? _it.chunk->GetEnd()
                                             : _end.in_chunk);
    }
    bool operator==(const ConstIterator& it) const = default;
    BufferOffset Position() const { return _it; }

   private:
    BufferOffset _it;
    BufferOffset _end;
  };

  ConstIterator begin() const { return ConstIterator{_begin, _end}; }
  ConstIterator end() const { return ConstIterator{_end, _end}; }

  void RemovePrefix(size_t size) {
    auto piece = begin();
    for (; size != 0 && size >= (*piece).size(); ++piece) {
      size -= (*piece).size();
    }
    _begin = piece.Position();
    _begin.in_chunk += size;
  }

  void CopyTo(uint8_t* out) const {
    for (const auto piece : *this) {
      std::memcpy(out, piece.data(), piece.size());
      out += piece.size();
    }
  }

  size_t Size() const {
    size_t size = 0;
    for (const auto piece : *this) {
      size += piece.size();
    }
    return size;
  }

  std::string_view Copy(std::string& scratch) const {
    scratch.resize_and_overwrite(Size(), [&](char* out, size_t size) {
      CopyTo(reinterpret_cast<uint8_t*>(out));
      return size;
    });
    return scratch;
  }

  std::string_view Contiguous(std::string& scratch) const {
    if (_begin.chunk != _end.chunk) {
      return Copy(scratch);
    }
    return Empty() ? std::string_view{} : AsChars(*begin());
  }

 private:
  BufferOffset _begin;
  BufferOffset _end;
};

struct Chain {
  Chunk* head = nullptr;
  Chunk* tail = nullptr;
  size_t bytes = 0;

  ~Chain() {
    auto* chunk = head;
    while (chunk) {
      Chunk::Destroy(std::exchange(chunk, chunk->Next()));
    }
  }
  Chain() = default;
  Chain(Chunk* head_p, Chunk* tail_p, size_t bytes_p)
    : head{head_p}, tail{tail_p}, bytes{bytes_p} {}
  Chain(Chain&& other) noexcept
    : head{std::exchange(other.head, nullptr)},
      tail{std::exchange(other.tail, nullptr)},
      bytes{std::exchange(other.bytes, 0)} {}
  Chain& operator=(Chain&& other) noexcept {
    std::swap(head, other.head);
    std::swap(tail, other.tail);
    std::swap(bytes, other.bytes);
    return *this;
  }

  void Append(Chain&& other) {
    if (!other.head) {
      return;
    }
    if (!head) {
      *this = std::move(other);
      return;
    }
    tail->AppendChunk(other.head);
    tail = std::exchange(other.tail, nullptr);
    other.head = nullptr;
    bytes += std::exchange(other.bytes, 0);
  }
};

class ChunkPool {
 public:
  explicit ChunkPool(size_t limit) noexcept : _limit{limit} {}
  ChunkPool(const ChunkPool&) = delete;
  ChunkPool& operator=(const ChunkPool&) = delete;
  ~ChunkPool();

  Chunk* Take(size_t capacity);
  void Give(Chain chain);
  void Resize(size_t limit);
  bool Enabled() const noexcept {
    return _limit.load(std::memory_order_relaxed) != 0;
  }

 private:
  absl::Mutex _lock;
  std::vector<Chunk*> _chunks ABSL_GUARDED_BY(_lock);
  std::atomic<size_t> _limit;
};

class Buffer {
 public:
  Buffer(size_t min_growth, size_t max_growth,
         size_t flush_size = std::numeric_limits<size_t>::max(),
         std::function<void(SequenceView)> flush_callback = {});
  Buffer(const Buffer&) = delete;
  Buffer& operator=(const Buffer&) = delete;

  size_t TotalCommitted() const {
    return _total_committed.load(std::memory_order_relaxed);
  }

  size_t TotalConsumed() const {
    return _total_consumed.load(std::memory_order_relaxed);
  }

  void Flush();
  Chain ReleaseChain();
  void SpliceCommitted(Chain&& chain, bool need_flush);
  void FlushDone();
  bool FlushDone(SequenceView& next);
  void FlushStart();

  std::span<uint8_t> Reserve(size_t min_capacity, size_t chunk_bytes = 0);
  void CommitWrite(size_t size);
  size_t Backlog() const noexcept {
    return _total_committed.load(std::memory_order_acquire) -
           _total_consumed.load(std::memory_order_acquire);
  }
  bool Readable() noexcept {
    RefreshReadable();
    return _consumed.chunk && !(_head == _consumed.chunk &&
                                _head->GetBegin() == _consumed.in_chunk);
  }
  std::string_view Front() noexcept;
  void Consume(size_t size);
  void RetainConsumed(Chain* sink) noexcept { _retained = sink; }
  void UsePool(ChunkPool* pool) noexcept { _pool = pool; }

  BufferOffset ReadableEnd() noexcept {
    RefreshReadable();
    return _consumed;
  }
  SequenceView ReadableView() noexcept;
  SequenceView ReadableView(size_t length) noexcept {
    ReadCursor cursor;
    return ReadableView(length, cursor);
  }
  SequenceView ReadableView(size_t length, ReadCursor& cursor) noexcept;

  SequenceView Written() const noexcept {
    return SequenceView{BufferOffset{_head, _head->GetBegin()},
                        BufferOffset{_tail, _tail->GetEnd()}};
  }
  void Clear() noexcept;

  ~Buffer() {
    D_ASSERT(!_tail->Next());
    FreeTill(nullptr);
  }

 private:
  friend class Writer;

  Chunk* GrowFor(size_t n);
  void AppendSpanning(std::string_view data);
  void Rewind(Chunk* mark_chunk, size_t mark_end);
  void Grow(size_t capacity);

  Chunk* CreateChunk(size_t size) const;

  void SendData() const;

  void FreeTill(const Chunk* end);
  void Release(Chunk* chunk);

  void RefreshReadable() noexcept {
    _consumed = _committed.load(std::memory_order_acquire);
  }
  BufferOffset FirstReadable() const noexcept;
  void AddCommitted(size_t size) noexcept {
    _total_committed.store(
      _total_committed.load(std::memory_order_relaxed) + size,
      std::memory_order_relaxed);
  }

  std::function<void(SequenceView)> _flush_callback;
  const size_t _flush_size;
  size_t _volatile_size{0};
  std::atomic<size_t> _total_committed{0};
  std::atomic<size_t> _total_consumed{0};

  const size_t _max_growth;
  mutable size_t _growth;
  std::atomic<BufferOffset> _committed;
  BufferOffset _consumed;

  Chunk* _head{nullptr};
  Chunk* _tail{nullptr};
  Chain* _retained{nullptr};
  ChunkPool* _pool{nullptr};
};

class Writer {
 public:
  [[gnu::always_inline]] explicit Writer(Buffer& buffer)
    : _buffer{&buffer},
      _mark_chunk{buffer._tail},
      _mark_end{buffer._tail->GetEnd()} {}

  Writer(const Writer&) = delete;
  Writer& operator=(const Writer&) = delete;
  Writer(Writer&& other) noexcept
    : _buffer{std::exchange(other._buffer, nullptr)},
      _mark_chunk{other._mark_chunk},
      _mark_end{other._mark_end},
      _written{other._written} {}
  Writer& operator=(Writer&&) = delete;

  ~Writer() {
    if (_buffer) [[unlikely]] {
      _buffer->Rewind(_mark_chunk, _mark_end);
    }
  }

  template<size_t N>
  [[gnu::always_inline]] void Write(const char (&lit)[N]) {
    static_assert(N > 1, "Write() of an empty string literal is a no-op");
    WriteBytes(lit, N - 1);
  }

  [[gnu::always_inline]] void Write(std::string_view data) {
    WriteBytes(data.data(), data.size());
  }

  [[nodiscard]] [[gnu::always_inline]] uint8_t* Alloc(size_t n) {
    auto* tail = GrabTail(n);
    auto* p = tail->WritableData() + tail->GetEnd();
    tail->AdjustEnd(n);
    _written += n;
    return p;
  }

  template<typename Op>
  [[gnu::always_inline]] void Write(size_t capacity, Op op) {
    static_assert(std::is_invocable_r_v<size_t, Op, uint8_t*>,
                  "op must take the write cursor and return the bytes written");
    auto* tail = GrabTail(capacity);
    const size_t n = std::move(op)(tail->WritableData() + tail->GetEnd());
    tail->AdjustEnd(n);
    _written += n;
  }

  size_t Written() const { return _written; }

  size_t Room() const noexcept { return _buffer->_tail->FreeSpace(); }

  struct Mark {
    Chunk* chunk;
    size_t end;
    size_t written;
  };

  Mark Position() const noexcept {
    return {_buffer->_tail, _buffer->_tail->GetEnd(), _written};
  }

  bool Contiguous(const Mark& mark) const noexcept {
    return mark.chunk == _buffer->_tail;
  }

  std::string_view Since(const Mark& mark) const noexcept {
    D_ASSERT(Contiguous(mark));
    return {
      reinterpret_cast<const char*>(mark.chunk->WritableData()) + mark.end,
      _written - mark.written};
  }

  void Truncate(const Mark& mark) {
    _buffer->Rewind(mark.chunk, mark.end);
    _written = mark.written;
  }

  [[gnu::always_inline]] size_t Commit(bool need_flush) {
    auto* buf = std::exchange(_buffer, nullptr);
    buf->AddCommitted(_written);
    buf->_volatile_size += _written;
    if (need_flush || buf->_volatile_size >= buf->_flush_size) [[unlikely]] {
      buf->FlushStart();
    }
    return _written;
  }

 private:
  [[gnu::always_inline]] void WriteBytes(const char* src, size_t n) {
    D_ASSERT(src);
    auto* tail = _buffer->_tail;
    _written += n;
    if (n <= tail->FreeSpace()) [[likely]] {
      std::memcpy(tail->WritableData() + tail->GetEnd(), src, n);
      tail->AdjustEnd(n);
    } else {
      _buffer->AppendSpanning({src, n});
    }
  }

  [[nodiscard]] [[gnu::always_inline]] Chunk* GrabTail(size_t n) {
    auto* tail = _buffer->_tail;
    if (n <= tail->FreeSpace()) [[likely]] {
      return tail;
    }
    return _buffer->GrowFor(n);
  }

  Buffer* _buffer;
  Chunk* _mark_chunk;
  size_t _mark_end;
  size_t _written = 0;
};

inline void Append(Buffer& buffer, std::string_view data) {
  Writer writer{buffer};
  writer.Write(data);
  writer.Commit(false);
}

}  // namespace duckdb::message
namespace sdb::message {

using duckdb::message::Append;
using duckdb::message::AsChars;
using duckdb::message::Buffer;
using duckdb::message::BufferOffset;
using duckdb::message::Chain;
using duckdb::message::Chunk;
using duckdb::message::ChunkPool;
using duckdb::message::kChunkPadding;
using duckdb::message::ReadCursor;
using duckdb::message::SequenceView;
using duckdb::message::Writer;

}  // namespace sdb::message
