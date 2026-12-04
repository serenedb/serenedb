////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <cstdint>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/tracked.hpp>
#include <new>
#include <span>
#include <string_view>

namespace sdb::message {

class Chunk {
 public:
  static Chunk* Create(size_t capacity, irs::LocalBudget* budget) {
    SDB_ASSERT(capacity != 0);
    return new Chunk{capacity, budget};
  }

  Chunk* AppendChunk(Chunk* chunk) {
    SDB_ASSERT(!_next);
    return _next = chunk;
  }

  void SetBegin(size_t begin) {
    SDB_ASSERT(_begin <= _capacity);
    _begin = begin;
    // _begin <= _end, but we cannot touch _end without data race
  }

  size_t GetBegin() const { return _begin; }
  size_t GetEnd() const { return _end; }

  void AdjustEnd(size_t size) {
    _end += size;
    SDB_ASSERT(_end <= _capacity);
  }

  // Rewind the write position to an earlier absolute offset (Buffer::Discard).
  void SetEnd(size_t end) {
    SDB_ASSERT(end <= _capacity);
    _end = end;
  }

  // Detach and return the next-chunk chain (Buffer::Discard frees it).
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

  size_t Size() const { return _end - _begin; }

  Chunk* Next() const { return _next; }

  std::span<const uint8_t> Data(size_t end) const {
    return {_data + _begin, end - _begin};
  }
  uint8_t* WritableData() { return _data; }

  ~Chunk() {
    if (!_data) {
      return;
    }
    if (_budget) {
      irs::TrackedAllocator<uint8_t>{*_budget}.deallocate(_data, _capacity);
    } else {
      ::operator delete(_data, _capacity);
    }
  }

 private:
  Chunk(size_t capacity, irs::LocalBudget* budget)
    : _data{budget ? irs::TrackedAllocator<uint8_t>{*budget}.allocate(capacity)
                   : static_cast<uint8_t*>(::operator new(capacity))},
      _capacity{capacity},
      _budget{budget} {}

  uint8_t* _data;
  size_t _begin{0};
  size_t _end{0};
  size_t _capacity;
  irs::LocalBudget* _budget;
  Chunk* _next{nullptr};
};

struct BufferOffset {
  const Chunk* chunk = nullptr;
  size_t in_chunk = 0;

  bool operator==(const BufferOffset& other) const = default;

  explicit operator bool() const { return chunk; }
};

}  // namespace sdb::message
