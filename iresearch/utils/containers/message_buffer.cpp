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

#include "iresearch/utils/containers/message_buffer.hpp"

#include <algorithm>

namespace duckdb {
namespace message {

Buffer::Buffer(size_t min_growth, size_t max_growth, size_t flush_size,
               std::function<void(SequenceView)> flush_callback)
  : _flush_callback{std::move(flush_callback)},
    _flush_size{flush_size},
    _max_growth{max_growth},
    _growth{min_growth} {
  _head = _tail = CreateChunk(0);
}

void Buffer::FlushStart() {
  D_ASSERT(_tail);
  const BufferOffset tail_offset{_tail, _tail->GetEnd()};
  _volatile_size = 0;
  if (_committed.exchange(tail_offset, std::memory_order_acq_rel)) {
    return;
  }

  D_ASSERT(!_consumed);
  _consumed = tail_offset;
  SendData();
}

void Buffer::Grow(size_t capacity) {
  _tail = _tail->AppendChunk(CreateChunk(capacity));
  D_ASSERT(_tail->GetBegin() == _tail->GetEnd());
}

void Buffer::Flush() {
  if (_volatile_size != 0) {
    FlushStart();
  }
}

Chain Buffer::ReleaseChain() {
  const size_t bytes = std::exchange(_volatile_size, 0);
  if (bytes == 0) {
    return {};
  }
  auto* head = std::exchange(_head, nullptr);
  auto* tail = std::exchange(_tail, nullptr);
  _head = _tail = CreateChunk(0);
  return Chain{head, tail, bytes};
}

void Buffer::SpliceCommitted(Chain&& chain, bool need_flush) {
  if (!chain.head) {
    return;
  }
  _tail->AppendChunk(chain.head);
  _tail = chain.tail;
  chain.head = nullptr;
  chain.tail = nullptr;
  AddCommitted(chain.bytes);
  _volatile_size += std::exchange(chain.bytes, 0);
  if (need_flush || _volatile_size >= _flush_size) {
    FlushStart();
  }
}

std::span<uint8_t> Buffer::Reserve(size_t min_capacity, size_t chunk_bytes) {
  if (_tail->FreeSpace() < min_capacity) {
    Grow(std::max(min_capacity, chunk_bytes));
  }
  return {_tail->WritableData() + _tail->GetEnd(), _tail->FreeSpace()};
}

void Buffer::CommitWrite(size_t size) {
  AddCommitted(size);
  _tail->AdjustEnd(size);
  _committed.store(BufferOffset{_tail, _tail->GetEnd()},
                   std::memory_order_release);
}

namespace {

size_t ReadableEndOf(const Chunk* chunk, const BufferOffset& readable) {
  return chunk == readable.chunk ? readable.in_chunk : chunk->GetEnd();
}

}  // namespace

std::string_view Buffer::Front() noexcept {
  RefreshReadable();

  while (_consumed && _head != _consumed.chunk &&
         _head->GetBegin() == ReadableEndOf(_head, _consumed)) {
    Release(std::exchange(_head, _head->Next()));
  }
  const auto data =
    _head->Data(_head->GetBegin(), ReadableEndOf(_head, _consumed));
  return {reinterpret_cast<const char*>(data.data()), data.size()};
}

BufferOffset Buffer::FirstReadable() const noexcept {
  D_ASSERT(_consumed);
  const Chunk* chunk = _head;
  while (chunk != _consumed.chunk && chunk->GetBegin() == chunk->GetEnd()) {
    chunk = chunk->Next();
  }
  return {chunk, chunk->GetBegin()};
}

SequenceView Buffer::ReadableView() noexcept {
  RefreshReadable();
  return _consumed ? SequenceView{FirstReadable(), _consumed} : SequenceView{};
}

SequenceView Buffer::ReadableView(size_t length, ReadCursor& cursor) noexcept {
  RefreshReadable();
  if (length == 0 || !_consumed) {
    return {};
  }
  const size_t consumed = _total_consumed.load(std::memory_order_relaxed);
  if (!cursor.at || cursor.consumed != consumed) {
    cursor = {FirstReadable(), length, consumed};
  }
  auto& at = cursor.at;
  auto& left = cursor.left;
  for (;;) {
    const size_t available = ReadableEndOf(at.chunk, _consumed) - at.in_chunk;
    if (left <= available) {
      return SequenceView{FirstReadable(),
                          BufferOffset{at.chunk, at.in_chunk + left}};
    }
    left -= available;
    if (at.chunk == _consumed.chunk) {
      at.in_chunk += available;
      return {};
    }
    at.chunk = at.chunk->Next();
    D_ASSERT(at.chunk);
    at.in_chunk = at.chunk->GetBegin();
  }
}

void Buffer::Consume(size_t size) {
  _total_consumed.store(_total_consumed.load(std::memory_order_relaxed) + size,
                        std::memory_order_release);
  RefreshReadable();
  while (size != 0) {
    const size_t available =
      ReadableEndOf(_head, _consumed) - _head->GetBegin();
    if (size < available) {
      _head->SetBegin(_head->GetBegin() + size);
      return;
    }
    size -= available;
    if (_head == _consumed.chunk) {
      D_ASSERT(size == 0);
      _head->SetBegin(_consumed.in_chunk);
      return;
    }
    Release(std::exchange(_head, _head->Next()));
  }
}

void Buffer::Release(Chunk* chunk) {
  if (!_retained && (!_pool || !_pool->Enabled())) {
    Chunk::Destroy(chunk);
    return;
  }
  chunk->DetachNext();
  Chain released{chunk, chunk, 0};
  if (_retained) {
    _retained->Append(std::move(released));
  } else {
    _pool->Give(std::move(released));
  }
}

void Buffer::Clear() noexcept {
  FreeTill(_tail);
  _head->Reset();
  _volatile_size = 0;
  _committed.store(BufferOffset{}, std::memory_order_relaxed);
  _consumed = BufferOffset{};
  _total_consumed.store(TotalCommitted(), std::memory_order_relaxed);
}

Chunk* Buffer::GrowFor(size_t n) {
  Grow(n);
  return _tail;
}

void Buffer::AppendSpanning(std::string_view data) {
  const size_t room = _tail->FreeSpace();
  std::memcpy(_tail->WritableData() + _tail->GetEnd(), data.data(), room);
  _tail->AdjustEnd(room);
  data.remove_prefix(room);
  Grow(data.size());
  std::memcpy(_tail->WritableData(), data.data(), data.size());
  _tail->AdjustEnd(data.size());
}

void Buffer::Rewind(Chunk* mark_chunk, size_t mark_end) {
  auto* chunk = mark_chunk->DetachNext();
  while (chunk) {
    Chunk::Destroy(std::exchange(chunk, chunk->Next()));
  }
  mark_chunk->SetEnd(mark_end);
  _tail = mark_chunk;
}

void Buffer::FlushDone() {
  SequenceView next;
  if (FlushDone(next) && _flush_callback) {
    _flush_callback(next);
  }
}

bool Buffer::FlushDone(SequenceView& next) {
  D_ASSERT(_consumed);
  D_ASSERT(_committed.load(std::memory_order_relaxed));
  FreeTill(_consumed.chunk);
  D_ASSERT(_head == _consumed.chunk);

  _head->SetBegin(_consumed.in_chunk);
  auto consumed = std::exchange(_consumed, {});
  auto committed = _committed.load(std::memory_order_acquire);
  if (committed == consumed &&
      _committed.compare_exchange_strong(committed, BufferOffset{},
                                         std::memory_order_acq_rel)) {
    return false;
  }
  _consumed = committed;
  next = SequenceView{BufferOffset{_head, _head->GetBegin()}, _consumed};
  return true;
}

void Buffer::SendData() const {
  D_ASSERT(_consumed);
  D_ASSERT(_head != _consumed.chunk || _head->GetBegin() <= _consumed.in_chunk);
  if (!_flush_callback) {
    return;
  }
  SequenceView data{BufferOffset{_head, _head->GetBegin()}, _consumed};
  _flush_callback(data);
}

Chunk* Buffer::CreateChunk(size_t size) const {
  while (_growth < size) [[unlikely]] {
    _growth *= 2;
  }
  size = std::max(size, _growth);
  _growth = std::min(_max_growth, _growth * 2);
  if (_pool && _pool->Enabled()) {
    if (auto* chunk = _pool->Take(size)) {
      return chunk;
    }
  }
  return Chunk::Create(size);
}

ChunkPool::~ChunkPool() {
  for (auto* chunk : _chunks) {
    Chunk::Destroy(chunk);
  }
}

Chunk* ChunkPool::Take(size_t capacity) {
  absl::MutexLock lock{_lock};
  if (_chunks.empty() || _chunks.back()->Capacity() < capacity) {
    return nullptr;
  }
  auto* chunk = _chunks.back();
  _chunks.pop_back();
  chunk->Reset();
  return chunk;
}

void ChunkPool::Resize(size_t limit) {
  absl::MutexLock lock{_lock};
  _chunks.reserve(limit);
  _limit.store(limit, std::memory_order_relaxed);
  while (_chunks.size() > limit) {
    Chunk::Destroy(_chunks.back());
    _chunks.pop_back();
  }
}

void ChunkPool::Give(Chain chain) {
  absl::MutexLock lock{_lock};
  const auto limit = _limit.load(std::memory_order_relaxed);
  while (chain.head) {
    auto* chunk = std::exchange(chain.head, chain.head->DetachNext());
    if (_chunks.size() < limit) {
      _chunks.push_back(chunk);
    } else {
      Chunk::Destroy(chunk);
    }
  }
  chain.tail = nullptr;
}

void Buffer::FreeTill(const Chunk* end) {
  while (_head != end) {
    D_ASSERT(_head);
    auto* prev_head = std::exchange(_head, _head->Next());
    Chunk::Destroy(prev_head);
  }
}

}  // namespace message
}  // namespace duckdb
