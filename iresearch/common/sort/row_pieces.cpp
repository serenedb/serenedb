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
#include <bit>
#include <iterator>
#include <span>
#include <utility>

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs {
namespace {

using duckdb::data_ptr_t;
using duckdb::FlatVector;
using duckdb::PhysicalType;
using duckdb::TupleDataCollection;

uint32_t RowsShift(size_t bytes, size_t row_bytes) {
  return static_cast<uint32_t>(
    std::bit_width(std::max<size_t>(bytes / row_bytes, 1)) - 1);
}

}  // namespace

uint32_t SortedPiece::PageShift(const RowFormat& format, size_t row_bytes) {
  constexpr auto kChunkShift =
    static_cast<uint32_t>(std::countr_zero(size_t{STANDARD_VECTOR_SIZE}));
  const uint32_t shift = RowsShift(ordering::tuning::kPage, row_bytes);
  return format.Layout().AllConstant() ? shift : std::min(shift, kChunkShift);
}

data_ptr_t RowHeap::Take(duckdb::Allocator& allocator, size_t size) {
  constexpr size_t kLeastBlock = size_t{1} << 12;
  constexpr size_t kMostBlock = size_t{1} << 18;
  if (size == 0) {
    return nullptr;
  }
  while (_block != _blocks.size() && size > _blocks[_block].GetSize() - _at) {
    ++_block;
    _at = 0;
  }
  if (_block == _blocks.size()) {
    const size_t block =
      _blocks.empty() ? size
                      : std::max(size, std::clamp(_bytes, kLeastBlock, kMostBlock));
    _blocks.push_back(allocator.Allocate(block));
    _bytes += block;
  }
  _used += size;
  return _blocks[_block].get() + std::exchange(_at, _at + size);
}

void RowHeap::Restart() {
  if (_bytes > 2 * ordering::tuning::kUnit) {
    *this = {};
    return;
  }
  _block = 0;
  _at = 0;
  _used = 0;
}

size_t SortedPiece::Bytes() const {
  size_t bytes = heap.Bytes();
  for (const auto& block : rows) {
    bytes += block.GetSize();
  }
  if (IsKept()) {
    bytes += 2 * size * sizeof(uint64_t);
  }
  return bytes;
}

RowUnit::RowUnit(const RowFormat& format, duckdb::Allocator& allocator)
  : _format{format},
    _allocator{allocator},
    _most_moved{MostMoved(format.Columns())},
    _block_shift{RowsShift(ordering::tuning::kUnit, format.Width())},
    _keys{format.Columns().KeyTypes(), format.Columns().KeyModifiers(), 0,
          KeyColumns::TextOwner::Caller},
    _copier{format} {
  TupleDataCollection::InitializeChunkState(_state, format.Columns().Types());
  for (const auto& key : format.Columns().Keys()) {
    if (key.is_text_word) {
      std::erase(_state.column_ids, key.column);
    }
  }
  const auto& types = format.Columns().KeyTypes();
  std::vector<bool> is_text;
  is_text.reserve(types.size());
  for (const auto& type : types) {
    is_text.push_back(type.InternalType() == PhysicalType::VARCHAR);
  }
  _key_values.Initialize(allocator, types, is_text);
}

size_t RowUnit::MostBytes(const RowFormat& format, size_t unit_bytes,
                          size_t wide_bytes) {
  size_t sorting = KeyColumns::kSortingBytes + sizeof(uint32_t);
  for (const auto& type : format.Columns().KeyTypes()) {
    sorting += 2 * KeyColumns::ColumnBytes(type);
  }
  const size_t width = format.Width();
  const size_t most_moved = MostMoved(format.Columns());
  const size_t least_wide = std::max(width, most_moved);
  const auto filled = [&](size_t bytes, size_t rows) {
    return bytes + rows * sorting +
           STANDARD_VECTOR_SIZE * (least_wide + sorting);
  };
  if (width > most_moved) {
    return filled(wide_bytes, wide_bytes / least_wide);
  }
  const size_t moved = filled(
    unit_bytes, unit_bytes / std::max(width, ordering::tuning::kUnitRowBytes));
  return format.Layout().AllConstant()
           ? moved
           : std::max(moved, filled(wide_bytes, wide_bytes / least_wide));
}

bool RowUnit::IsWide() const {
  return _size * _format.Width() + _heap.Used() > _size * _most_moved;
}

bool RowUnit::Full(size_t unit_bytes, size_t wide_bytes) const {
  const size_t bytes = _size * _format.Width() + _heap.Used();
  return IsWide() ? bytes >= wide_bytes
                  : std::max(bytes, _size * ordering::tuning::kUnitRowBytes) >=
                      unit_bytes;
}

void RowUnit::MakeRoom(size_t rows) {
  const size_t block_rows = size_t{1} << _block_shift;
  while (_blocks.size() * block_rows < rows) {
    _blocks.push_back(_allocator.Allocate(block_rows * _format.Width()));
  }
}

void RowUnit::Append(duckdb::DataChunk& rows) {
  const size_t count = rows.size();
  MakeRoom(_size + count);
  TupleDataCollection::ToUnifiedFormat(_state, rows);
  const size_t together = _format.RowsTogether();
  for (size_t begin = 0; begin < count; begin += together) {
    AppendSlice(rows, begin, std::min(count - begin, together));
  }
  AppendKeys(rows);
  _size += count;
}

void RowUnit::LocateRows(size_t begin, size_t count) {
  auto* const locations =
    FlatVector::GetDataMutable<data_ptr_t>(_state.row_locations);
  const auto place = Places();
  for (size_t i = 0; i < count; ++i) {
    locations[i] = RowAt(place(begin + i));
  }
}

void RowUnit::AppendSlice(duckdb::DataChunk& rows, size_t begin, size_t count) {
  LocateRows(_size + begin, count);
  const auto slice = count == rows.size()
                       ? *FlatVector::IncrementalSelectionVector()
                       : _slices.Slice(begin, count);
  if (!_format.Layout().AllConstant()) {
    TupleDataCollection::ComputeHeapSizes(_state, rows, slice, count);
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
  _format.Rows().Scatter(_state, rows, slice, count);
  _format.StoreTextWords(
    rows, begin, count,
    FlatVector::GetData<data_ptr_t>(_state.row_locations));
}

void RowUnit::AppendKeys(duckdb::DataChunk& rows) {
  const auto& all = *FlatVector::IncrementalSelectionVector();
  const auto keys = _format.Columns().Keys();
  _key_values.Reset();
  bool are_located = rows.size() <= _format.RowsTogether();
  for (size_t i = 0; i < keys.size(); ++i) {
    auto& values = _key_values.data[i];
    if (values.GetType().InternalType() == PhysicalType::VARCHAR) {
      if (!std::exchange(are_located, true)) {
        LocateRows(_size, rows.size());
      }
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
  uint32_t* const order = RoomFor(_order, _size);
  const bool in_order = KeyColumns::Sorter{_keys}.Sort(0, _size, order);
  const bool keeps = IsWide();
  SortedPiece piece = keeps || in_order ? TakeRows() : CopyRows(order);
  piece.size = _size;
  piece.width = _format.Width();
  piece.ranges = _keys.Ranges();
  if (keeps) {
    piece.order = std::make_unique_for_overwrite<uint64_t[]>(_size);
    const RowPlaces places = piece.Places();
    for (size_t i = 0; i < _size; ++i) {
      piece.order[i] = places(order[i]);
    }
    piece.words = _keys.StartWords(order);
    piece.fields = _format.StartFields(piece.ranges);
  }
  _keys.Clear();
  _size = 0;
  return piece;
}

SortedPiece RowUnit::TakeRows() {
  SortedPiece piece;
  piece.page_shift = _block_shift;
  const auto used = _blocks.begin() + static_cast<ptrdiff_t>(
                                        ((_size - 1) >> _block_shift) + 1);
  piece.rows.assign(std::make_move_iterator(_blocks.begin()),
                    std::make_move_iterator(used));
  _blocks.erase(_blocks.begin(), used);
  piece.heap = std::exchange(_heap, {});
  return piece;
}

SortedPiece RowUnit::CopyRows(const uint32_t* order) {
  SortedPiece piece;
  piece.page_shift =
    SortedPiece::PageShift(_format, _format.Width() + _heap.Used() / _size);
  const size_t page = size_t{1} << piece.page_shift;
  for (size_t begin = 0; begin < _size; begin += page) {
    piece.rows.push_back(_copier.Page(
      _allocator, std::min(_size - begin, page),
      [&](size_t at, std::span<ordering::WordRow> rows) {
        const uint32_t* const from = order + begin + at;
        const RowPlaces places = Places();
        for (size_t i = 0; i < rows.size(); ++i) {
          rows[i].row = places(from[i]);
        }
      }));
  }
  _heap.Restart();
  return piece;
}

}  // namespace irs
