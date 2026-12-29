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
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/common/sorting/row_format.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/row/tuple_data_states.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/key_bits.hpp"
#include "iresearch/utils/ordering/key_sorter.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class RowHeap {
 public:
  void Place(duckdb::Allocator& allocator, std::span<const duckdb::idx_t> sizes,
             duckdb::data_ptr_t* to);
  void Add(RowHeap&& more);
  void Restart();

  size_t Bytes() const { return _bytes; }
  size_t Used() const { return _used; }

 private:
  TrackedVector<duckdb::AllocatedData> _blocks;
  size_t _block = 0;
  size_t _at = 0;
  size_t _bytes = 0;
  size_t _used = 0;
  size_t _expected = 0;
};

class WordPerRow {
 public:
  WordPerRow() = default;
  WordPerRow(duckdb::Allocator& allocator, size_t rows)
    : _data{allocator.Allocate(rows * sizeof(uint64_t))} {}

  explicit operator bool() const { return _data.get() != nullptr; }
  uint64_t* Data() { return reinterpret_cast<uint64_t*>(_data.get()); }
  const uint64_t* Data() const {
    return reinterpret_cast<const uint64_t*>(_data.get());
  }
  size_t Bytes() const { return _data.GetSize(); }

 private:
  duckdb::AllocatedData _data;
};

struct SortedPiece {
  static constexpr uint32_t kOneBlock = 63;

  TrackedVector<duckdb::AllocatedData> rows;
  WordPerRow addresses;
  WordPerRow words;
  size_t size = 0;
  size_t width = 0;
  uint32_t block_bits = kOneBlock;
  std::vector<ordering::KeyBits::Field> fields;
  std::vector<KeyRange> ranges;
  RowHeap texts;

  uint64_t Row(size_t at) const {
    return addresses
             ? addresses.Data()[at]
             : reinterpret_cast<uintptr_t>(rows[at >> block_bits].get()) +
                 (at & (BlockRows() - 1)) * width;
  }

  bool IsInBlocks() const { return size > BlockRows(); }
  size_t BlockRows() const { return size_t{1} << block_bits; }
  size_t BlockEnd(size_t at) const {
    return std::min(size, ((at >> block_bits) + 1) << block_bits);
  }
  std::span<duckdb::AllocatedData> BlocksBefore(size_t row) {
    return IsInBlocks() ? std::span{rows}.first(row >> block_bits)
                        : std::span<duckdb::AllocatedData>{};
  }

  void Prefetch(size_t at) const {
    if (words) {
      __builtin_prefetch(words.Data() + at);
    } else {
      __builtin_prefetch(RowAt(Row(at)));
    }
  }

  template<typename Use>
  void WithWords(const RowWords::Source& source, size_t begin, Use use) const {
    const auto value_of = [&](uint32_t part) {
      return [packed = words.Data() + begin,
              field = fields[RowWords::PartOf(source.key, part)]](size_t i) {
        return field.ValueIn(packed[i]);
      };
    };
    const auto word_at = value_of(source.part);
    if (source.part == kNullRank || !source.has_null ||
        !ranges[source.key].has_null) {
      use(word_at);
      return;
    }
    use([rank_at = value_of(kNullRank), word_at,
         valid = uint64_t{source.nulls_first}, null_word = source.null_word](
          size_t i) { return rank_at(i) == valid ? word_at(i) : null_word; });
  }

  size_t Bytes() const {
    size_t bytes = texts.Bytes() + addresses.Bytes() + words.Bytes();
    for (const auto& block : rows) {
      bytes += block.GetSize();
    }
    return bytes;
  }
};

class RowUnit {
 public:
  enum class Rows : uint8_t {
    Copied,
    InBlocks,
    Collected,
  };

  RowUnit(const RowFormat& format, duckdb::Allocator& allocator);

  RowUnit(const RowUnit&) = delete;
  RowUnit& operator=(const RowUnit&) = delete;

  static size_t BytesBesideRow(const RowFormat& format);

  size_t Size() const { return _size; }
  size_t Bytes() const {
    return _size * (_format.Width() + _bytes_beside_row) + _heap.Used();
  }

  void Append(duckdb::DataChunk& rows, size_t expected_rows, bool streams);
  void Sort();
  uint64_t SortedRow(size_t at) const { return Row(_order[at]); }
  SortedPiece TakeFirst(size_t count, bool streams, Rows rows);
  void Clear();

  void Shorten(SortedPiece& piece, size_t count);

 private:
  uint64_t Row(size_t at) const {
    return _format.RowsStay()
             ? _addresses[at]
             : reinterpret_cast<uintptr_t>(_rows.front().get()) +
                 at * _format.Width();
  }
  duckdb::data_ptr_t MakeRoom(size_t count, size_t expected_rows);
  void AppendSlice(duckdb::DataChunk& rows, size_t begin, size_t count,
                   duckdb::data_ptr_t to);
  void AppendKeys(duckdb::DataChunk& rows);
  template<typename RowOf>
  duckdb::AllocatedData CopyRows(size_t count, size_t heap_bytes, bool streams,
                                 const RowOf& row_of);

  const RowFormat& _format;
  duckdb::Allocator& _allocator;
  const size_t _bytes_beside_row;
  TrackedVector<duckdb::AllocatedData> _rows;
  TrackedVector<uint64_t> _addresses;
  ScratchVector<duckdb::data_t> _stage;
  size_t _size = 0;
  RowHeap _heap;
  duckdb::TupleDataChunkState _state;
  KeyColumns _keys;
  duckdb::DataChunk _key_values;
  RowCopier _copier;
  RowSlices _slices;
  ordering::SortBuffers _buffers;
  ScratchVector<uint32_t> _order;
  bool _is_in_order = false;
};

}  // namespace irs
