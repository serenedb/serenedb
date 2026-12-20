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

#include "iresearch/common/sorting/row_pieces.hpp"

#include <algorithm>
#include <utility>

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs {
namespace {

using duckdb::data_ptr_t;
using duckdb::FlatVector;
using duckdb::PhysicalType;
using duckdb::TupleDataCollection;

constexpr size_t kMostRows = ordering::tuning::kUnitRows + STANDARD_VECTOR_SIZE;
static_assert(kMostRows <= size_t{1} << 16);

}  // namespace

void RowHeap::Reserve(duckdb::Allocator& allocator, size_t size) {
  _blocks.push_back(allocator.Allocate(size));
  _next = _blocks.back().get();
  _left = size;
  _bytes += size;
}

data_ptr_t RowHeap::Take(duckdb::Allocator& allocator, size_t size) {
  constexpr size_t kLeastBlock = size_t{1} << 12;
  constexpr size_t kMostBlock = size_t{1} << 18;
  if (size > _left) {
    Reserve(allocator,
            std::max(size, std::clamp(_bytes, kLeastBlock, kMostBlock)));
  }
  _left -= size;
  _used += size;
  return std::exchange(_next, _next + size);
}

RowUnit::RowUnit(const RowFormat& format, duckdb::Allocator& allocator)
  : _format{format},
    _allocator{allocator},
    _keys{format.Columns().KeyTypes(), format.Columns().KeyModifiers(), 0,
          KeyColumns::TextOwner::Caller},
    _copier{format} {
  TupleDataCollection::InitializeChunkState(_state, format.Columns().Types());
  const auto& types = format.Columns().KeyTypes();
  std::vector<bool> is_text;
  is_text.reserve(types.size());
  for (const auto& type : types) {
    is_text.push_back(type.InternalType() == PhysicalType::VARCHAR);
  }
  _key_values.Initialize(allocator, types, is_text);
}

size_t RowUnit::MostBytes(const RowFormat& format, size_t unit_bytes) {
  const size_t rows =
    std::min(unit_bytes / format.Width() + STANDARD_VECTOR_SIZE, kMostRows);
  const size_t heap = format.Layout().AllConstant() ? 0 : unit_bytes;
  size_t sorting = KeyColumns::kSortingBytes + sizeof(uint16_t);
  for (const auto& type : format.Columns().KeyTypes()) {
    sorting += KeyColumns::ColumnBytes(type);
  }
  return rows * (format.Width() + ordering::tuning::kMovedRow + sorting) + heap;
}

bool RowUnit::Full(size_t unit_bytes) const {
  return _size >= ordering::tuning::kUnitRows ||
         _size * _format.Width() + _heap.Bytes() >= unit_bytes;
}

void RowUnit::MakeRoom(size_t rows) {
  if (rows <= _capacity) {
    return;
  }
  _capacity =
    std::min(std::max({rows, 2 * _capacity, _expected}), kMostRows);
  const size_t bytes = _capacity * _format.Width();
  if (_rows.IsSet()) {
    _rows.Reallocate(bytes);
  } else {
    _rows = _allocator.Allocate(bytes);
  }
}

void RowUnit::Append(duckdb::DataChunk& rows) {
  const size_t count = rows.size();
  SDB_ASSERT(_size < ordering::tuning::kUnitRows);
  MakeRoom(_size + count);
  const size_t width = _format.Width();
  auto* const locations =
    FlatVector::GetDataMutable<data_ptr_t>(_state.row_locations);
  for (size_t i = 0; i < count; ++i) {
    locations[i] = _rows.get() + (_size + i) * width;
  }
  TupleDataCollection::ToUnifiedFormat(_state, rows);
  const auto& all = *FlatVector::IncrementalSelectionVector();
  if (!_format.Layout().AllConstant()) {
    TupleDataCollection::ComputeHeapSizes(_state, rows, all, count);
    const auto* const sizes =
      FlatVector::GetData<duckdb::idx_t>(_state.heap_sizes);
    size_t bytes = 0;
    for (size_t i = 0; i < count; ++i) {
      bytes += sizes[i];
    }
    data_ptr_t heap = _heap.Take(_allocator, bytes);
    auto* const heaps =
      FlatVector::GetDataMutable<data_ptr_t>(_state.heap_locations);
    for (size_t i = 0; i < count; ++i) {
      heaps[i] = heap;
      heap += sizes[i];
    }
  }
  _format.Rows().Scatter(_state, rows, all, count);
  AppendKeys(rows);
  _size += count;
}

void RowUnit::AppendKeys(duckdb::DataChunk& rows) {
  const auto& all = *FlatVector::IncrementalSelectionVector();
  const auto keys = _format.Columns().Keys();
  _key_values.Reset();
  for (size_t i = 0; i < keys.size(); ++i) {
    auto& values = _key_values.data[i];
    if (values.GetType().InternalType() == PhysicalType::VARCHAR) {
      _format.Rows().Gather(_state.row_locations, all, rows.size(),
                            keys[i].column, values, all, nullptr);
    } else {
      values.Reference(rows.data[keys[i].column]);
    }
  }
  _key_values.SetChildCardinality(rows.size());
  _keys.Append(_key_values);
}

SortedPiece RowUnit::Sort() {
  uint16_t* const order = RoomFor(_order, _size);
  const bool in_order = KeyColumns::Sorter{_keys}.Sort(0, _size, order);
  const size_t width = _format.Width();
  const bool moves =
    _size * width + _heap.Bytes() <= _size * ordering::tuning::kMovedRow;
  SortedPiece piece;
  if (!in_order && moves) {
    piece = MoveRows(order, _keys.Ranges());
    _heap = {};
  } else {
    if (_capacity - _size > STANDARD_VECTOR_SIZE) {
      _rows.Reallocate(_size * width);
    }
    piece = {
      .rows = std::move(_rows),
      .order = nullptr,
      .heap = std::exchange(_heap, {}),
      .size = _size,
      .width = width,
      .ranges = _keys.Ranges(),
    };
    _capacity = 0;
    if (!in_order) {
      piece.order = std::make_unique_for_overwrite<uint16_t[]>(_size);
      std::copy_n(order, _size, piece.order.get());
    }
  }
  _keys.Clear();
  _expected = std::exchange(_size, 0) + STANDARD_VECTOR_SIZE;
  return piece;
}

SortedPiece RowUnit::MoveRows(const uint16_t* order,
                              std::vector<KeyRange> ranges) {
  const size_t width = _format.Width();
  const uint64_t first = reinterpret_cast<uintptr_t>(_rows.get());
  PieceWriter writer = Write(_size, _heap.Used(), std::move(ranges));
  std::array<ordering::WordRow, STANDARD_VECTOR_SIZE> rows;
  for (size_t begin = 0; begin < _size; begin += rows.size()) {
    const size_t count = std::min(_size - begin, rows.size());
    for (size_t i = 0; i < count; ++i) {
      rows[i].row = first + order[begin + i] * width;
    }
    writer.Add(std::span{rows}.first(count));
  }
  return writer.Finish();
}

PieceWriter::PieceWriter(const RowFormat& format, duckdb::Allocator& allocator,
                         RowCopier& copier, size_t rows, size_t heap,
                         std::vector<KeyRange> ranges)
  : _allocator{allocator},
    _copier{copier},
    _piece{
      .rows = allocator.Allocate(rows * format.Width()),
      .order = nullptr,
      .heap = {},
      .size = 0,
      .width = format.Width(),
      .ranges = std::move(ranges),
    } {
  if (heap != 0) {
    _piece.heap.Reserve(allocator, heap);
  }
}

void PieceWriter::Add(std::span<const ordering::WordRow> rows) {
  const data_ptr_t heap = _piece.heap.Take(_allocator, _copier.HeapBytes(rows));
  _copier.Copy(rows, _piece.rows.get() + _piece.size * _piece.width, heap,
               reinterpret_cast<uintptr_t>(heap));
  _piece.size += rows.size();
}

}  // namespace irs
