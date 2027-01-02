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

#include "server/execution/sort/row_pieces.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>

#include <algorithm>
#include <bit>
#include <ranges>
#include <span>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/stream_copy.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs {

using duckdb::data_ptr_t;
using duckdb::FlatVector;
using duckdb::PhysicalType;
using duckdb::TupleDataCollection;

void RowHeap::Place(duckdb::Allocator& allocator,
                    std::span<const duckdb::idx_t> sizes, data_ptr_t* to) {
  constexpr size_t kLeastBlock = size_t{1} << 12;
  constexpr size_t kMostBlock = size_t{1} << 18;
  size_t left = absl::c_accumulate(sizes, size_t{0});
  _used += left;
  if (left == 0) {
    std::fill_n(to, sizes.size(), nullptr);
    return;
  }
  for (size_t i = 0; i != sizes.size();) {
    if (_block == _blocks.size()) {
      const size_t wanted = _blocks.empty()
                              ? _expected
                              : std::clamp(_bytes, kLeastBlock, kMostBlock);
      const size_t block = std::max(left, wanted);
      _blocks.push_back(allocator.Allocate(block));
      _bytes += block;
    }
    const data_ptr_t block = _blocks[_block].get();
    const size_t room = _blocks[_block].GetSize();
    for (; i != sizes.size() && sizes[i] <= room - _at; ++i) {
      to[i] = block + _at;
      _at += sizes[i];
      left -= sizes[i];
    }
    if (i != sizes.size()) {
      ++_block;
      _at = 0;
    }
  }
}

void RowHeap::Add(RowHeap&& more) {
  _blocks.append_range(std::views::as_rvalue(more._blocks));
  _bytes += more._bytes;
  _used += more._used;
}

void RowHeap::Restart() {
  if (_blocks.size() > 1 || _bytes > 2 * _used) {
    _blocks.clear();
    _bytes = 0;
    _expected = _used + _used / 8;
  }
  _block = 0;
  _at = 0;
  _used = 0;
}

RowUnit::RowUnit(const RowFormat& format, duckdb::Allocator& allocator)
  : _format{format},
    _allocator{allocator},
    _bytes_beside_row{BytesBesideRow(format)},
    _addresses(allocator),
    _stage(allocator),
    _keys{format.Columns().KeyTypes(), format.Columns().KeyModifiers(), 0,
          KeyColumns::TextOwner::Caller, allocator},
    _copier{format},
    _buffers{.entries = ordering::SortBuffer<uint64_t>{allocator},
             .items = ordering::SortBuffer<ordering::WordRow>{allocator}},
    _order(allocator) {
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

size_t RowUnit::BytesBesideRow(const RowFormat& format) {
  return KeyColumns::kMostSortingBytes + sizeof(uint32_t) +
         format.KeyArrayBytes() + (format.RowsStay() ? sizeof(uint64_t) : 0);
}

data_ptr_t RowUnit::MakeRoom(size_t count, size_t expected_rows) {
  const size_t width = _format.Width();
  const size_t wanted =
    _size == 0 ? count : std::max(_size + count, expected_rows);
  if (!_format.KeysInRows()) {
    _keys.MakeRoom(wanted);
  }
  if (_format.RowsStay()) {
    const data_ptr_t rows =
      _rows.emplace_back(_allocator.Allocate(count * width)).get();
    for (size_t i = 0; i < count; ++i) {
      _addresses.push_back(reinterpret_cast<uintptr_t>(rows) + i * width);
    }
    return rows;
  }
  const size_t used = _size * width;
  const size_t room = _rows.empty() ? 0 : _rows.front().GetSize();
  if (used + count * width > room) {
    auto more = _allocator.Allocate(std::max(wanted * width, 2 * used));
    if (used != 0) {
      std::copy_n(_rows.front().get(), used, more.get());
    }
    _rows.clear();
    _rows.push_back(std::move(more));
  }
  return _rows.front().get() + used;
}

void RowUnit::Append(duckdb::DataChunk& rows, size_t expected_rows,
                     bool streams) {
  const size_t count = rows.size();
  const size_t width = _format.Width();
  const size_t together = _format.RowsTogether();
  const data_ptr_t to = MakeRoom(count, expected_rows);
  const data_ptr_t stage =
    _format.RowsStay() && streams ? RoomFor(_stage, together * width) : nullptr;
  TupleDataCollection::ToUnifiedFormat(_state, rows);
  _key_values.Reset();
  for (size_t begin = 0; begin < count; begin += together) {
    const size_t size = std::min(count - begin, together);
    const data_ptr_t place = to + begin * width;
    AppendSlice(rows, begin, size, stage ? stage : place);
    if (stage) {
      StreamCopy(place, stage, size * width);
    }
  }
  AppendKeys(rows);
  _size += count;
}

void RowUnit::AppendSlice(duckdb::DataChunk& rows, size_t begin, size_t count,
                          data_ptr_t to) {
  auto* const locations =
    FlatVector::GetDataMutable<data_ptr_t>(_state.row_locations);
  const size_t width = _format.Width();
  for (size_t i = 0, row = 0; i < count; ++i, row += width) {
    locations[i] = to + row;
  }
  const auto slice = _slices.Slice(begin, count);
  if (!_format.Layout().AllConstant()) {
    TupleDataCollection::ComputeHeapSizes(_state, rows, slice, count);
    _heap.Place(_allocator,
                {FlatVector::GetData<duckdb::idx_t>(_state.heap_sizes), count},
                FlatVector::GetDataMutable<data_ptr_t>(_state.heap_locations));
  }
  _format.Rows().Scatter(_state, rows, slice, count);
  _format.StoreTextWords(rows, begin, count, locations);
  const auto keys = _format.Columns().Keys();
  for (size_t i = 0; i < keys.size(); ++i) {
    if (auto& texts = _key_values.data[i];
        texts.GetType().InternalType() == PhysicalType::VARCHAR) {
      _format.Rows().Gather(_state.row_locations,
                            *FlatVector::IncrementalSelectionVector(), count,
                            keys[i].column, texts, slice, nullptr);
    }
  }
}

void RowUnit::AppendKeys(duckdb::DataChunk& rows) {
  const auto keys = _format.Columns().Keys();
  for (size_t i = 0; i < keys.size(); ++i) {
    if (auto& values = _key_values.data[i];
        values.GetType().InternalType() != PhysicalType::VARCHAR) {
      values.Reference(rows.data[keys[i].column]);
    }
  }
  _key_values.SetChildCardinality(rows.size());
  _keys.Append(_key_values);
  if (_format.KeysInRows()) {
    _keys.DropRows();
  }
}

void RowUnit::Sort() {
  uint32_t* const order = RoomFor(_order, _size);
  if (_format.KeysInRows()) {
    ordering::KeySorter<BlockValues> sorter{
      BlockValues{Row(0), _format.Width()}, _format.PartsFor(_keys.Ranges()),
      _size};
    _is_in_order = sorter.Sort(0, _size, order, _buffers);
  } else {
    _is_in_order = KeyColumns::Sorter{_keys}.Sort(0, _size, order);
  }
}

SortedPiece RowUnit::TakeFirst(size_t count, bool streams, Rows rows) {
  constexpr size_t kMostMoved = 512;
  constexpr size_t kBlocks = 8;
  const auto row_of = [&](size_t at) { return SortedRow(at); };
  const bool in_blocks = rows == Rows::InBlocks;
  const bool stay_together =
    _is_in_order && count == _size && !_format.RowsStay() && !in_blocks;
  const bool stay = !stay_together && !in_blocks && 2 * count > _size &&
                    (_format.RowsStay() || rows == Rows::Collected);
  const size_t texts =
    stay || count == _size ? _heap.Used() : _format.HeapBytes(count, row_of);
  const bool moves_texts =
    in_blocks || (!stay && !stay_together &&
                  texts <= std::max(count * kMostMoved, _heap.Used() / 2));
  const bool holds_words =
    rows != Rows::Collected &&
    count * _format.Width() + texts > count * ABSL_CACHELINE_SIZE;
  SortedPiece piece;
  if (stay || stay_together) {
    if (!_format.RowsStay()) {
      _rows.front().Reallocate(_size * _format.Width());
    }
    if (stay) {
      piece.addresses = {_allocator, count};
      uint64_t* const addresses = piece.addresses.Data();
      for (size_t i = 0; i < count; ++i) {
        addresses[i] = row_of(i);
      }
    }
    piece.rows = std::exchange(_rows, {});
  } else if (in_blocks) {
    piece.block_bits = static_cast<uint32_t>(
      std::bit_width(std::max(count / kBlocks, size_t{1})));
    for (size_t begin = 0; begin < count; begin += piece.BlockRows()) {
      const auto block_row = [&](size_t at) { return SortedRow(begin + at); };
      const size_t size = std::min(piece.BlockRows(), count - begin);
      piece.rows.push_back(
        CopyRows(size, _format.HeapBytes(size, block_row), streams, block_row));
    }
  } else {
    piece.rows.push_back(
      CopyRows(count, moves_texts ? texts : 0, streams, row_of));
  }
  piece.size = count;
  piece.width = _format.Width();
  piece.ranges = _keys.Ranges();
  if (holds_words) {
    SDB_ASSERT(!_format.KeysInRows());
    piece.words = {_allocator, count};
    _keys.StartWords(std::span{_order}.first(count), streams,
                     piece.words.Data());
    piece.fields = _format.StartFields(piece.ranges);
  }
  if (!moves_texts) {
    piece.texts = std::exchange(_heap, {});
  }
  Clear();
  return piece;
}

void RowUnit::Clear() {
  if (_format.RowsStay()) {
    _rows.clear();
    _addresses.clear();
  }
  _heap.Restart();
  _keys.Clear();
  _size = 0;
}

void RowUnit::Shorten(SortedPiece& piece, size_t count) {
  const auto row_of = [&](size_t at) { return piece.Row(at); };
  auto rows = CopyRows(count, _format.HeapBytes(count, row_of), false, row_of);
  piece.rows.clear();
  piece.rows.push_back(std::move(rows));
  piece.block_bits = SortedPiece::kOneBlock;
  piece.addresses = {};
  piece.texts = {};
  if (piece.words) {
    WordPerRow words{_allocator, count};
    std::copy_n(piece.words.Data(), count, words.Data());
    piece.words = std::move(words);
  }
  piece.size = count;
}

template<typename RowOf>
duckdb::AllocatedData RowUnit::CopyRows(size_t count, size_t heap_bytes,
                                        bool streams, const RowOf& row_of) {
  return _copier.Block(_allocator, count, heap_bytes, streams,
                       [&](size_t begin, std::span<ordering::WordRow> rows) {
                         for (size_t i = 0; i < rows.size(); ++i) {
                           rows[i].row = row_of(begin + i);
                         }
                         const size_t width = _format.Width();
                         if (width > ABSL_CACHELINE_SIZE) {
                           for (const auto& row : rows) {
                             __builtin_prefetch(RowAt(row.row));
                             __builtin_prefetch(RowAt(row.row) + width - 1);
                           }
                         }
                       });
}

}  // namespace irs
