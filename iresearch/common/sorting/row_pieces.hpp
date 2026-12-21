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
#include <memory>
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/common/sorting/row_format.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/row/tuple_data_states.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"

namespace irs {

class RowHeap {
 public:
  duckdb::data_ptr_t Take(duckdb::Allocator& allocator, size_t size);
  void Restart();

  size_t Bytes() const { return _bytes; }
  size_t Used() const { return _used; }

 private:
  std::vector<duckdb::AllocatedData> _blocks;
  size_t _block = 0;
  size_t _at = 0;
  size_t _bytes = 0;
  size_t _used = 0;
};

struct SortedPiece {
  std::vector<duckdb::AllocatedData> rows;
  std::unique_ptr<ordering::WordRow[]> items;
  std::vector<SortedKey> keys;
  RowHeap heap;
  size_t size = 0;
  size_t width = 0;
  uint32_t page_shift = 0;
  std::vector<KeyRange> ranges;

  static uint32_t PageShift(const RowFormat& format, size_t rows,
                            size_t row_bytes);

  uint64_t Row(size_t at) const {
    if (items) {
      return items[at].row;
    }
    const size_t within = at & ((size_t{1} << page_shift) - 1);
    return reinterpret_cast<uintptr_t>(rows[at >> page_shift].get()) +
           within * width;
  }

  size_t PageEnd(size_t at) const {
    return std::min(size, ((at >> page_shift) + 1) << page_shift);
  }

  template<typename Use>
  void WithWords(const RowValues::Source& source, size_t begin,
                 Use use) const {
    const SortedKey& key = keys[source.key];
    const uint64_t valid = source.nulls_first;
    const uint64_t* const ranks =
      key.null_ranks ? key.null_ranks.get() + begin : nullptr;
    if (source.part == RowValues::kNullRank) {
      if (ranks) {
        use([ranks](size_t i) { return ranks[i]; });
      } else {
        use([valid](size_t) { return valid; });
      }
      return;
    }
    const auto with = [&](auto word_at) {
      if (ranks) {
        use([ranks, word_at, valid, null_word = source.null_word](size_t i) {
          return ranks[i] == valid ? word_at(i) : null_word;
        });
      } else {
        use(word_at);
      }
    };
    if (source.key == 0 && source.part == 0) {
      with([first = items.get() + begin](size_t i) { return first[i].word; });
    } else {
      with([words = key.words[source.part].get() + begin](size_t i) {
        return words[i];
      });
    }
  }

  bool HasTextWords(size_t shared) const {
    return ranges[0].shared.bytes.size() == shared;
  }

  size_t Bytes() const;
};

class RowUnit {
 public:
  RowUnit(const RowFormat& format, duckdb::Allocator& allocator);

  RowUnit(const RowUnit&) = delete;
  RowUnit& operator=(const RowUnit&) = delete;

  static size_t MostBytes(const RowFormat& format, size_t unit_bytes,
                          size_t wide_bytes);

  size_t Size() const { return _size; }
  bool Full(size_t unit_bytes, size_t wide_bytes) const;
  bool IsWide() const;

  void Append(duckdb::DataChunk& rows);
  SortedPiece Sort();

 private:
  auto Places() {
    return [blocks = _blocks.data(), shift = _block_shift,
            within = (size_t{1} << _block_shift) - 1,
            width = _format.Width()](size_t row) {
      return blocks[row >> shift].get() + (row & within) * width;
    };
  }
  void MakeRoom(size_t rows);
  void AppendKeys(duckdb::DataChunk& rows);
  SortedPiece KeepRows(const uint32_t* order);
  SortedPiece TakeRows();
  SortedPiece CopyRows(const uint32_t* order);

  const RowFormat& _format;
  duckdb::Allocator& _allocator;
  const uint32_t _block_shift;
  std::vector<duckdb::AllocatedData> _blocks;
  size_t _size = 0;
  RowHeap _heap;
  duckdb::TupleDataChunkState _state;
  KeyColumns _keys;
  duckdb::DataChunk _key_values;
  RowCopier _copier;
  ScratchVector<uint32_t> _order;
};

}  // namespace irs
