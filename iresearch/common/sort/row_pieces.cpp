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

#include <absl/base/optimization.h>

#include <algorithm>
#include <iterator>
#include <span>
#include <utility>

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"

namespace irs {

using duckdb::data_ptr_t;
using duckdb::FlatVector;
using duckdb::PhysicalType;
using duckdb::TupleDataCollection;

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
  _block = 0;
  _at = 0;
  _used = 0;
}

RowUnit::RowUnit(const RowFormat& format, duckdb::Allocator& allocator)
  : _format{format},
    _allocator{allocator},
    _sorted_row_bytes{SortedRowBytes(format)},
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

size_t RowUnit::SortedRowBytes(const RowFormat& format) {
  size_t bytes = format.Width() + KeyColumns::kSortingBytes + sizeof(uint32_t);
  for (const auto& type : format.Columns().KeyTypes()) {
    bytes += KeyColumns::ColumnBytes(type);
  }
  return bytes;
}

void RowUnit::MakeRoom(size_t rows) {
  if (rows * _format.Width() <= _rows.GetSize()) {
    return;
  }
  auto more = _allocator.Allocate(
    std::max(rows * _format.Width(), 2 * _rows.GetSize()));
  std::copy_n(_rows.get(), _size * _format.Width(), more.get());
  _rows = std::move(more);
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
  const data_ptr_t first = RowAt(Row(begin));
  const size_t width = _format.Width();
  for (size_t i = 0; i < count; ++i) {
    locations[i] = first + i * width;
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
  for (size_t i = 0; i < keys.size(); ++i) {
    auto& values = _key_values.data[i];
    if (values.GetType().InternalType() == PhysicalType::VARCHAR) {
      LocateRows(_size, rows.size());
      _format.Rows().Gather(_state.row_locations, all, rows.size(),
                            keys[i].column, values, all, nullptr);
    } else {
      values.Reference(rows.data[keys[i].column]);
    }
  }
  _key_values.SetChildCardinality(rows.size());
  _keys.Append(_key_values);
}

SortedPiece RowUnit::Sort(bool streams) {
  uint32_t* const order = RoomFor(_order, _size);
  KeyColumns::Sorter{_keys}.Sort(0, _size, order);
  const bool holds_words =
    _size * _format.Width() + _heap.Used() > _size * ABSL_CACHELINE_SIZE;
  SortedPiece piece = CopyRows(order, streams);
  piece.size = _size;
  piece.width = _format.Width();
  piece.ranges = _keys.Ranges();
  if (holds_words) {
    piece.words = _keys.StartWords(order, streams);
    piece.fields = _format.StartFields(piece.ranges);
  }
  _keys.Clear();
  _size = 0;
  return piece;
}

SortedPiece RowUnit::CopyRows(const uint32_t* order, bool streams) {
  constexpr size_t kMostMoved = 512;
  const bool moves_texts = _heap.Used() <= _size * kMostMoved;
  SortedPiece piece;
  piece.rows = _copier.Block(
    _allocator, _size, moves_texts ? _heap.Used() : 0, streams,
    [&](size_t begin, std::span<ordering::WordRow> rows) {
      for (size_t i = 0; i < rows.size(); ++i) {
        rows[i].row = Row(order[begin + i]);
      }
      const size_t width = _format.Width();
      if (width > ABSL_CACHELINE_SIZE) {
        for (const auto& row : rows) {
          __builtin_prefetch(RowAt(row.row));
          __builtin_prefetch(RowAt(row.row) + width - 1);
        }
      }
    });
  if (moves_texts) {
    _heap.Restart();
  } else {
    piece.texts = std::exchange(_heap, {});
  }
  return piece;
}

}  // namespace irs
