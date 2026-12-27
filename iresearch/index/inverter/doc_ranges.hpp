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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>

#include "iresearch/index/iterators.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

class DocRanges {
 public:
  struct Block {
    Block* next;
    uint32_t size;
    uint32_t capacity;
    doc_id_t marks[];
  };

  void Push(duckdb::ArenaAllocator& arena, doc_id_t doc) {
    SDB_ASSERT(doc >= 0);
    if (!_last) [[unlikely]] {
      Grow(arena);
      _last->marks[_last->size++] = doc;
      return;
    }
    const auto last = LastDoc();
    SDB_ASSERT(last <= doc);
    if (last == doc) {
      return;
    }
    if (_last->size == _last->capacity) [[unlikely]] {
      Grow(arena);
    }
    auto size = _last->size;
    const bool next = doc == last + 1;
    size -= static_cast<uint32_t>(next) & (_last->marks[size - 1] < 0);
    _last->marks[size] = next ? ~doc : doc;
    _last->size = size + 1;
  }

  void PushRange(duckdb::ArenaAllocator& arena, doc_id_t first,
                 uint32_t count) {
    SDB_ASSERT(count != 0);
    Push(arena, first);
    if (count != 1) {
      Push(arena, first + 1);
      _last->marks[_last->size - 1] =
        ~(first + static_cast<doc_id_t>(count) - 1);
    }
  }

  bool Empty() const noexcept { return !_last; }

  bool Covers(size_t rows) const noexcept {
    return _last && _last->size == std::min<size_t>(rows, 2) &&
           _last->marks[0] == 0 &&
           (rows == 1 || _last->marks[1] == ~static_cast<doc_id_t>(rows - 1));
  }

  const Block* LastBlock() const noexcept { return _last; }

 private:
  static constexpr uint32_t kMinMarks = 4;
  static constexpr uint32_t kMaxMarks = 1024;

  doc_id_t LastDoc() const noexcept {
    const auto mark = _last->marks[_last->size - 1];
    return mark < 0 ? ~mark : mark;
  }

  IRS_NO_INLINE void Grow(duckdb::ArenaAllocator& arena) {
    const auto capacity =
      _last ? std::min(2 * _last->capacity, kMaxMarks) : kMinMarks;
    auto* const block = reinterpret_cast<Block*>(
      arena.AllocateAligned(sizeof(Block) + capacity * sizeof(doc_id_t)));
    block->next = block;
    block->size = 0;
    block->capacity = capacity;
    if (_last) {
      block->marks[block->size++] = _last->marks[--_last->size];
      block->next = std::exchange(_last->next, block);
    }
    _last = block;
  }

  Block* _last = nullptr;
};

class DocRangesCursor final : public TermPostings {
 public:
  explicit DocRangesCursor(const DocRanges& ranges) noexcept
    : _last{ranges.LastBlock()}, _block{_last ? _last->next : nullptr} {}
  explicit DocRangesCursor(std::span<const doc_id_t> docs) noexcept
    : _marks{docs} {}

  uint32_t NextDocs(doc_id_t* docs, uint32_t* /*freqs*/) final {
    uint32_t n = 0;
    while (n != doc_limits::kBlockSize) {
      if (_next == _end) {
        if (_marks.empty()) {
          if (!_block) {
            break;
          }
          _marks = {_block->marks, _block->size};
          _block = _block == _last ? nullptr : _block->next;
        }
        const auto mark = _marks.front();
        _marks = _marks.subspan(1);
        if (mark >= 0) {
          docs[n++] = mark;
          _next = _end = mark + 1;
          continue;
        }
        _end = ~mark + 1;
      }
      const auto take = std::min(doc_limits::kBlockSize - n,
                                 static_cast<uint32_t>(_end - _next));
      for (uint32_t i = 0; i != take; ++i) {
        docs[n + i] = _next + static_cast<doc_id_t>(i);
      }
      n += take;
      _next += static_cast<doc_id_t>(take);
    }
    return n;
  }

 private:
  std::span<const doc_id_t> _marks;
  const DocRanges::Block* _last = nullptr;
  const DocRanges::Block* _block = nullptr;
  doc_id_t _next = 0;
  doc_id_t _end = 0;
};

}  // namespace irs
