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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <utility>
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
  void Reserve(duckdb::Allocator& allocator, size_t size);
  duckdb::data_ptr_t Take(duckdb::Allocator& allocator, size_t size);
  size_t Bytes() const { return _bytes; }
  size_t Used() const { return _used; }

 private:
  std::vector<duckdb::AllocatedData> _blocks;
  duckdb::data_ptr_t _next = nullptr;
  size_t _left = 0;
  size_t _bytes = 0;
  size_t _used = 0;
};

struct SortedPiece {
  duckdb::AllocatedData rows;
  std::unique_ptr<uint16_t[]> order;
  RowHeap heap;
  size_t size = 0;
  size_t width = 0;
  std::vector<KeyRange> ranges;

  uint64_t Row(size_t at) const {
    return reinterpret_cast<uintptr_t>(rows.get()) +
           (order ? order[at] : at) * width;
  }

  size_t Bytes() const {
    return rows.GetSize() + (order ? size * sizeof(uint16_t) : 0) +
           heap.Bytes();
  }
};

class PieceWriter {
 public:
  PieceWriter(const RowFormat& format, duckdb::Allocator& allocator,
              RowCopier& copier, size_t rows, size_t heap,
              std::vector<KeyRange> ranges);

  void Add(std::span<const ordering::WordRow> rows);
  SortedPiece Finish() { return std::move(_piece); }

 private:
  duckdb::Allocator& _allocator;
  RowCopier& _copier;
  SortedPiece _piece;
};

class RowUnit {
 public:
  RowUnit(const RowFormat& format, duckdb::Allocator& allocator);

  RowUnit(const RowUnit&) = delete;
  RowUnit& operator=(const RowUnit&) = delete;

  static size_t MostBytes(const RowFormat& format, size_t unit_bytes);

  size_t Size() const { return _size; }
  bool Full(size_t unit_bytes) const;

  void Append(duckdb::DataChunk& rows);
  SortedPiece Sort();
  PieceWriter Write(size_t rows, size_t heap, std::vector<KeyRange> ranges) {
    return {_format, _allocator, _copier, rows, heap, std::move(ranges)};
  }

 private:
  void MakeRoom(size_t rows);
  void AppendKeys(duckdb::DataChunk& rows);
  SortedPiece MoveRows(const uint16_t* order, std::vector<KeyRange> ranges);

  const RowFormat& _format;
  duckdb::Allocator& _allocator;
  duckdb::AllocatedData _rows;
  size_t _capacity = 0;
  size_t _expected = 0;
  size_t _size = 0;
  RowHeap _heap;
  duckdb::TupleDataChunkState _state;
  KeyColumns _keys;
  duckdb::DataChunk _key_values;
  RowCopier _copier;
  ScratchVector<uint16_t> _order;
};

}  // namespace irs
