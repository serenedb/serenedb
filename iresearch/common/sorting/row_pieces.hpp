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
#include "iresearch/utils/ordering/key_bits.hpp"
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

struct RowPlaces {
  const duckdb::AllocatedData* blocks;
  size_t width;
  uint32_t shift;

  uint64_t operator()(size_t row) const {
    const size_t within = row & ((size_t{1} << shift) - 1);
    return reinterpret_cast<uintptr_t>(blocks[row >> shift].get()) +
           within * width;
  }
};

struct SortedPiece {
  std::vector<duckdb::AllocatedData> rows;
  std::unique_ptr<uint64_t[]> order;
  std::unique_ptr<uint64_t[]> words;
  std::vector<ordering::KeyBits::Field> fields;
  RowHeap heap;
  size_t size = 0;
  size_t width = 0;
  uint32_t page_shift = 0;
  std::vector<KeyRange> ranges;

  bool IsKept() const { return order != nullptr; }

  RowPlaces Places() const { return {rows.data(), width, page_shift}; }

  uint64_t Row(size_t at) const { return order ? order[at] : Places()(at); }

  void Prefetch(size_t at) const {
    if (order) {
      __builtin_prefetch(order.get() + at);
      __builtin_prefetch(words.get() + at);
    } else {
      __builtin_prefetch(RowAt(Places()(at)));
    }
  }

  size_t PageEnd(size_t at) const {
    return std::min(size, ((at >> page_shift) + 1) << page_shift);
  }

  template<typename Use>
  void WithWords(const RowValues::Source& source, size_t begin,
                 Use use) const {
    const auto value_of = [&](uint32_t part) {
      return [packed = words.get() + begin,
              field = fields[RowValues::PartOf(source.key, part)]](size_t i) {
        return field.ValueIn(packed[i]);
      };
    };
    const auto rank_at = value_of(RowValues::kNullRank);
    if (source.part == RowValues::kNullRank) {
      use(rank_at);
      return;
    }
    const auto word_at = value_of(source.part);
    if (!ranges[source.key].has_null) {
      use(word_at);
      return;
    }
    use([rank_at, word_at, valid = uint64_t{source.nulls_first},
         null_word = source.null_word](size_t i) {
      return rank_at(i) == valid ? word_at(i) : null_word;
    });
  }

  size_t Bytes() const;
};

class RowUnit {
 public:
  RowUnit(const RowFormat& format, duckdb::Allocator& allocator);

  RowUnit(const RowUnit&) = delete;
  RowUnit& operator=(const RowUnit&) = delete;

  static bool CanBeWide(const RowFormat& format);
  static size_t SortedRowBytes(const RowFormat& format);

  size_t Size() const { return _size; }
  size_t Bytes() const { return _size * _sorted_row_bytes + _heap.Used(); }
  bool IsWide() const;

  void Append(duckdb::DataChunk& rows);
  SortedPiece Sort();

 private:
  RowPlaces Places() const {
    return {_pages.data(), _format.Width(), _format.PageShift()};
  }
  void MakeRoom(size_t rows);
  void LocateRows(size_t begin, size_t count);
  void AppendSlice(duckdb::DataChunk& rows, size_t begin, size_t count);
  void AppendKeys(duckdb::DataChunk& rows);
  SortedPiece TakeRows();
  SortedPiece CopyRows(const uint32_t* order);

  const RowFormat& _format;
  duckdb::Allocator& _allocator;
  const size_t _most_moved;
  const size_t _sorted_row_bytes;
  std::vector<duckdb::AllocatedData> _pages;
  size_t _size = 0;
  RowHeap _heap;
  duckdb::TupleDataChunkState _state;
  KeyColumns _keys;
  duckdb::DataChunk _key_values;
  RowCopier _copier;
  RowSlices _slices;
  ScratchVector<uint32_t> _order;
};

}  // namespace irs
