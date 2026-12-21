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

#include "iresearch/index/iterators.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

class DocRanges {
 public:
  void Push(doc_id_t doc) {
    SDB_ASSERT(doc >= 0);
    if (_size == _marks.size()) [[unlikely]] {
      _marks.resize(std::max(kMinMarks, 2 * _size));
    }
    if (_size == 0) [[unlikely]] {
      _marks[_size++] = doc;
      return;
    }
    const auto last = Last();
    SDB_ASSERT(last <= doc);
    if (last == doc) {
      return;
    }
    const bool next = doc == last + 1;
    _size -= static_cast<size_t>(next) & (_marks[_size - 1] < 0);
    _marks[_size++] = next ? ~doc : doc;
  }

  void PushRange(doc_id_t first, uint32_t count) {
    SDB_ASSERT(count != 0);
    Push(first);
    if (count != 1) {
      Push(first + 1);
      _marks[_size - 1] = ~(first + static_cast<doc_id_t>(count) - 1);
    }
  }

  bool Empty() const noexcept { return _size == 0; }

  bool Covers(size_t rows) const noexcept {
    return _size == std::min<size_t>(rows, 2) && _size != 0 && _marks[0] == 0 &&
           Last() == static_cast<doc_id_t>(rows - 1);
  }

  std::span<const doc_id_t> Marks() const noexcept {
    return {_marks.data(), _size};
  }

  size_t Memory() const noexcept {
    return _marks.capacity() * sizeof(doc_id_t);
  }

 private:
  static constexpr size_t kMinMarks = 4;

  doc_id_t Last() const noexcept {
    const auto mark = _marks[_size - 1];
    return mark < 0 ? ~mark : mark;
  }

  ScratchVector<doc_id_t> _marks;
  size_t _size = 0;
};

class DocRangesCursor final : public TermPostings {
 public:
  explicit DocRangesCursor(const DocRanges& ranges) noexcept
    : _marks{ranges.Marks()} {}

  uint32_t NextDocs(doc_id_t* docs, uint32_t* /*freqs*/) final {
    uint32_t n = 0;
    while (n != doc_limits::kBlockSize) {
      if (_next == _end) {
        if (_marks.empty()) {
          break;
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
  doc_id_t _next = 0;
  doc_id_t _end = 0;
};

}  // namespace irs
