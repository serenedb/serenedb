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
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/string_copy.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/stream_copy.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/utils/sort/key_plan.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"
#include "server/execution/collection/tuple_data_states.hpp"
#include "server/execution/sort/keyed_rows.hpp"

namespace irs {

inline duckdb::data_ptr_t RowAt(uint64_t row) {
  return reinterpret_cast<duckdb::data_ptr_t>(row);
}

class RowWords {
 public:
  static constexpr uint32_t kParts = kNullRank + 1;

  static constexpr size_t PartOf(size_t key, uint32_t part) {
    return key * kParts + part;
  }

  struct Source {
    uint32_t offset = 0;
    uint32_t column = 0;
    uint32_t key = 0;
    uint32_t part = 0;
    duckdb::PhysicalType type = duckdb::PhysicalType::INVALID;
    bool is_text_word = false;
    bool has_null = false;
    bool nulls_first = false;
    uint64_t flip = 0;
    uint64_t null_word = 0;
  };

  template<typename Use>
  void With(const Source& source, Use&& use) const {
    if (source.part == kNullRank) {
      use([column = source.column,
           nulls_first = source.nulls_first](uint64_t row) {
        return uint64_t{IsValid(row, column) == nulls_first};
      });
      return;
    }
    if (source.is_text_word) {
      WithWords<0, StoredTextWord>(source, use);
      return;
    }
    irs::Resolve<duckdb::FixedWidthTypes>(
      source.type, [&]<typename T> IRS_FORCE_INLINE {
        if (source.part == 0) {
          WithWords<0, T>(source, use);
        } else if constexpr (kOrderedWords<T> == 2) {
          WithWords<1, T>(source, use);
        }
      });
  }

  const void* Text(const Source& source, uint64_t row) const {
    return source.has_null && !IsValid(row, source.column)
             ? nullptr
             : RowAt(row) + source.offset;
  }

  static bool IsValid(uint64_t row, size_t column) {
    return (RowAt(row)[column / 8] >> (column % 8) & 1) != 0;
  }

  static void SetInvalid(duckdb::data_ptr_t row, size_t column) {
    row[column / 8] &= ~(1 << (column % 8));
  }

 private:
  template<size_t Part, typename T, typename Use>
  static void WithWords(const Source& source, Use& use) {
    const auto word_of = [offset = source.offset,
                          flip = source.flip](uint64_t row) {
      return OrderedWord<Part>(duckdb::Load<T>(RowAt(row) + offset)) ^ flip;
    };
    if (!source.has_null) {
      use(word_of);
      return;
    }
    use([word_of, column = source.column,
         null_word = source.null_word](uint64_t row) {
      return IsValid(row, column) ? word_of(row) : null_word;
    });
  }
};

class BlockValues {
 public:
  using Source = RowWords::Source;

  BlockValues(uint64_t first_row, size_t width)
    : _first_row{first_row}, _width{width} {}

  template<typename Use>
  void With(const Source& source, Use&& use) const {
    RowWords{}.With(source, [&](auto word_of) {
      use([word_of, first_row = _first_row, width = _width](uint64_t at) {
        return word_of(first_row + at * width);
      });
    });
  }

 private:
  uint64_t _first_row;
  size_t _width;
};

class KeyBounds {
 public:
  KeyBounds() = default;
  KeyBounds(duckdb::AllocatedData bounds, size_t most)
    : _bounds{std::move(bounds)}, _most{most} {}

  uint64_t Least() const { return reinterpret_cast<uintptr_t>(_bounds.get()); }
  uint64_t Most() const { return Least() + _most; }
  bool AreExact() const { return _most == 0; }
  size_t Bytes() const { return _bounds.GetSize(); }

 private:
  duckdb::AllocatedData _bounds;
  size_t _most = 0;
};

class RowFormat {
 public:
  using Parts = std::vector<ordering::KeyPart<RowWords::Source>>;
  using Plan = ordering::KeyPlan<RowWords>;

  RowFormat(duckdb::ClientContext& context, const KeyedRows& rows);

  RowFormat(const RowFormat&) = delete;
  RowFormat& operator=(const RowFormat&) = delete;

  const KeyedRows& Columns() const { return _columns; }
  const duckdb::TupleDataCollection& Rows() const { return _rows; }
  const duckdb::TupleDataLayout& Layout() const { return _rows.GetLayout(); }
  size_t Width() const { return _width; }
  size_t KeyArrayBytes() const { return _key_array_bytes; }
  bool RowsStay() const {
    constexpr size_t kMostCopied = 512;
    return _width > kMostCopied;
  }
  bool KeysInRows() const {
    return Layout().AllConstant() &&
           _width <= std::min<size_t>(_key_array_bytes, ABSL_CACHELINE_SIZE);
  }

  std::string SortKeyOf(uint64_t row) const;
  KeyBounds BoundsOf(duckdb::data_ptr_t row, duckdb::data_ptr_t heap,
                     size_t most_text) const;
  Parts PartsFor(std::span<const KeyRange> ranges) const;
  Plan PlanFor(std::span<const KeyRange> ranges) const {
    return Plan{RowWords{}, PartsFor(ranges)};
  }
  std::vector<ordering::KeyBits::Field> StartFields(
    std::span<const KeyRange> ranges) const;

  size_t RowsTogether() const {
    constexpr size_t kCachedBytes = size_t{1} << 16;
    constexpr size_t kLeast = 64;
    return std::clamp<size_t>(kCachedBytes / _width, kLeast,
                              STANDARD_VECTOR_SIZE);
  }

  template<typename RowOf>
  size_t HeapBytes(size_t count, const RowOf& row_of) const {
    if (Layout().AllConstant()) {
      return 0;
    }
    const size_t offset = Layout().GetHeapSizeOffset();
    size_t bytes = 0;
    for (size_t i = 0; i < count; ++i) {
      bytes += duckdb::Load<duckdb::idx_t>(RowAt(row_of(i)) + offset);
    }
    return bytes;
  }

  void StoreTextWords(const duckdb::DataChunk& rows, size_t begin, size_t count,
                      const duckdb::data_ptr_t* to) const;

 private:
  duckdb::Allocator& _allocator;
  const KeyedRows& _columns;
  duckdb::TupleDataCollection _rows;
  size_t _width;
  size_t _keys_width;
  size_t _key_array_bytes;
};

class RowSlices {
 public:
  duckdb::SelectionVector Slice(size_t begin, size_t count) {
    return begin == 0 ? *duckdb::FlatVector::IncrementalSelectionVector()
                      : duckdb::SelectionVector{_rows.data() + begin, count};
  }

 private:
  duckdb::SelectionVector _rows{duckdb::idx_t{0}, STANDARD_VECTOR_SIZE};
};

class RowGatherer {
 public:
  enum class HeldChunks : uint8_t {
    One,
    Several,
  };

  explicit RowGatherer(const RowFormat& format,
                       HeldChunks held = HeldChunks::One)
    : RowGatherer{format, format.Columns().Output(), held} {}
  RowGatherer(const RowFormat& format, std::vector<duckdb::column_t> columns,
              HeldChunks held = HeldChunks::One);

  duckdb::data_ptr_t* Rows();
  size_t RowsAhead() const {
    return _row_lines == 0 ? 0 : _format.RowsTogether() / 2;
  }
  void Gather(size_t count, duckdb::DataChunk& to,
              std::span<const duckdb::data_ptr_t> next = {});

 private:
  void PrefetchRows(std::span<const duckdb::data_ptr_t> rows, size_t begin,
                    size_t end) const;
  void GatherSlice(size_t begin, size_t count,
                   std::span<const duckdb::data_ptr_t> next,
                   duckdb::DataChunk& to);
  void GatherColumn(size_t at, const duckdb::SelectionVector& rows,
                    size_t count, duckdb::Vector& to);
  void GatherTexts(size_t begin, size_t count, size_t column, size_t words,
                   duckdb::Vector& to);

  struct Decoded {
    uint32_t at;
    size_t order;
    std::optional<uint32_t> exact;
  };

  void DecodeColumn(const Decoded& column, size_t count, duckdb::Vector& to);
  void CopyExact(uint32_t at, size_t count, duckdb::Vector& to);

  const RowFormat& _format;
  duckdb::TupleDataChunkState _state;
  size_t _row_lines = 0;
  size_t _fetched = 0;
  std::vector<uint32_t> _sliced;
  std::vector<uint32_t> _nested;
  std::vector<Decoded> _decoded;
  duckdb::Vector _encoded{duckdb::LogicalType::BLOB};
  RowSlices _slices;
};

void VerifyRows(const RowFormat& format, duckdb::data_ptr_t rows, size_t count);

class RowCopier {
 public:
  explicit RowCopier(const RowFormat& format);

  size_t Copy(std::span<const ordering::WordRow> rows, duckdb::data_ptr_t to,
              duckdb::data_ptr_t heap, uint64_t heap_address);

  template<typename Locate>
  duckdb::AllocatedData Block(duckdb::Allocator& allocator, size_t count,
                              size_t heap_bytes, bool streams,
                              const Locate& locate) {
    const size_t width = _format.Width();
    const size_t slack = heap_bytes == 0 ? 0 : duckdb::STRING_COPY_SLACK;
    auto block = allocator.Allocate(count * width + heap_bytes + slack);
    duckdb::data_ptr_t to = block.get();
    duckdb::data_ptr_t heap = heap_bytes == 0 ? nullptr : to + count * width;
    std::array<ordering::WordRow, STANDARD_VECTOR_SIZE> rows;
    for (size_t begin = 0; begin < count;) {
      const auto chunk =
        std::span{rows}.first(std::min(count - begin, _format.RowsTogether()));
      locate(begin, chunk);
      const size_t row_bytes = chunk.size() * width;
      const auto heap_address = reinterpret_cast<uintptr_t>(heap);
      if (streams) {
        const size_t moved =
          heap ? _format.HeapBytes(chunk.size(),
                                   [&](size_t i) { return chunk[i].row; })
               : 0;
        auto* const stage = RoomFor(_stage, row_bytes + moved + slack);
        Copy(chunk, stage, moved == 0 ? nullptr : stage + row_bytes,
             heap_address);
        StreamCopy(to, stage, row_bytes);
        if (moved != 0) {
          StreamCopy(heap, stage + row_bytes, moved);
          heap += moved;
        }
      } else {
        heap += Copy(chunk, to, heap, heap_address);
      }
      to += row_bytes;
      begin += chunk.size();
    }
    VerifyRows(_format, block.get(), count);
    return block;
  }

 private:
  const RowFormat& _format;
  duckdb::TupleDataChunkState _state;
  duckdb::Vector _moved{duckdb::LogicalType::POINTER};
  ScratchVector<duckdb::data_t> _stage;
};

void PointHeaps(const RowFormat& format, duckdb::data_ptr_t rows, size_t count,
                duckdb::data_ptr_t from, duckdb::data_ptr_t to);

}  // namespace irs
