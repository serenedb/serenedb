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

#include <absl/algorithm/container.h>

#include <functional>
#include <span>

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/reader_scan.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/string.hpp"

namespace irs {
namespace {

using column_internal::BorrowsBlockStrings;
using column_internal::FetchSegmentRows;

}  // namespace

ColumnReader::PointReader::PointReader(const SegmentReader& col_reader,
                                       const ColumnReader& col,
                                       bool random_access,
                                       const ScanColumn& column)
  : _ctx{col_reader, random_access},
    _reader{&col},
    _column{column},
    _stored{!col.InMemory() && !col.Patched() &&
            col._row_group_columns.empty()},
    _data{col.Patched() ? col.PatchBase() : &col, column},
    _validity{col.Validity()} {}

ColumnReader::PointReader::OpenBlock& ColumnReader::PointReader::Block(
  Blocks& blocks, uint64_t row) {
  auto& window = blocks.window;
  if (row < window.begin || row >= window.end) {
    window = blocks.reader->Locate(row, window);
  }
  auto& block = blocks.open[window.block];
  block.last_use = ++_uses;
  if (!block.segment) {
    const auto bytes = blocks.reader->_segments[window.block].byte_size;
    Evict(bytes);
    block.segment = blocks.reader->Open(window.block, _ctx, blocks.column);
    block.bytes = bytes;
    _open_bytes += bytes;
    _open.push_back(&block);
  }
  return block;
}

void ColumnReader::PointReader::Evict(uint64_t incoming) {
  constexpr uint64_t kOpenBytes = uint64_t{64} << 20;
  while (!_open.empty() && _open_bytes + incoming > kOpenBytes) {
    const auto oldest =
      absl::c_min_element(_open, [](const OpenBlock* l, const OpenBlock* r) {
        return l->last_use < r->last_use;
      });
    auto& block = **oldest;
    block.state = codecs::ColumnFetchState{};
    block.segment.reset();
    _open_bytes -= block.bytes;
    block.bytes = 0;
    *oldest = _open.back();
    _open.pop_back();
  }
}

IRS_FORCE_INLINE void ColumnReader::PointReader::FetchOne(
  Blocks& blocks, uint64_t row, duckdb::Vector& out, duckdb::idx_t out_offset) {
  auto& block = Block(blocks, row);
  const duckdb::idx_t local = row - blocks.window.begin;
  FetchSegmentRows(*block.segment, block.state, &local, 1, out,
                   *duckdb::FlatVector::IncrementalSelectionVector(),
                   out_offset);
}

void ColumnReader::FetchValues(PointReader& reader, uint64_t first,
                               uint64_t count, duckdb::Vector& out,
                               duckdb::idx_t at) const {
  reader.FetchPart(*this, first, count, out, at);
}

void ColumnReader::FetchScattered(PointReader& reader,
                                  std::span<const doc_id_t> rows,
                                  duckdb::Vector& out, duckdb::idx_t at) const {
  reader.FetchPart(*this, rows, out, at);
}

std::span<const doc_id_t> ColumnReader::PointReader::RowsFrom(
  uint64_t begin, std::span<const doc_id_t> docs) {
  if (begin == 0) {
    return docs;
  }
  _rows.resize(docs.size());
  absl::c_transform(docs, _rows.begin(), [&](doc_id_t doc) {
    return doc - static_cast<doc_id_t>(begin);
  });
  return _rows;
}

ColumnReader::PointReader::Part& ColumnReader::PointReader::PartOf(
  const ColumnReader& column) {
  auto& part = _parts[&column];
  if (!part) {
    part = std::make_unique<Part>(column);
  }
  return *part;
}

void ColumnReader::PointReader::FetchPart(const ColumnReader& part,
                                          uint64_t first, uint64_t count,
                                          duckdb::Vector& out,
                                          duckdb::idx_t at) {
  auto& blocks = PartOf(part).blocks;
  while (count != 0) {
    auto& block = Block(blocks, first);
    const auto rows = std::min<uint64_t>(
      {count, blocks.window.end - first, STANDARD_VECTOR_SIZE});
    _local.resize(rows);
    absl::c_iota(_local, first - blocks.window.begin);
    FetchSegmentRows(*block.segment, block.state, _local.data(), rows, out,
                     *duckdb::FlatVector::IncrementalSelectionVector(), at);
    first += rows;
    at += rows;
    count -= rows;
  }
}

std::span<uint64_t> ColumnReader::PointReader::FetchNumbers(
  const ColumnReader& part, uint64_t first, uint64_t count) {
  auto& numbers =
    ResetScratch(PartOf(part).numbers, duckdb::LogicalType::UBIGINT, count);
  FetchPart(part, first, count, numbers, 0);
  return {duckdb::FlatVector::GetDataMutable<uint64_t>(numbers), count};
}

std::span<uint64_t> ColumnReader::PointReader::FetchNumbers(
  const ColumnReader& part, std::span<const doc_id_t> rows) {
  auto& numbers = ResetScratch(PartOf(part).numbers,
                               duckdb::LogicalType::UBIGINT, rows.size());
  FetchPart(part, rows, numbers, 0);
  return {duckdb::FlatVector::GetDataMutable<uint64_t>(numbers), rows.size()};
}

duckdb::Vector& ColumnReader::PointReader::Values(const ColumnReader& part) {
  return ResetScratch(PartOf(part).values, part.Type());
}
bool ColumnReader::PointReader::FetchStored(uint64_t row, duckdb::Vector& out,
                                            duckdb::idx_t out_offset) {
  auto& valid = duckdb::FlatVector::ValidityMutable(out);
  if (row >= _reader->RowCount()) {
    valid.SetInvalid(out_offset);
    return false;
  }
  valid.SetValid(out_offset);
  if (_validity.reader) {
    FetchOne(_validity, row, out, out_offset);
    if (!valid.RowIsValid(out_offset)) {
      return false;
    }
  }
  FetchOne(_data, row, out, out_offset);
  return valid.RowIsValid(out_offset);
}

void ColumnReader::FetchPoints(PointReader& reader,
                               std::span<const doc_id_t> docs,
                               duckdb::Vector& out,
                               duckdb::idx_t out_offset) const {
  SDB_ASSERT(out_offset + docs.size() <= STANDARD_VECTOR_SIZE);
  const bool strings =
    out.GetType().InternalType() == duckdb::PhysicalType::VARCHAR;
  for (size_t i = 0; i < docs.size(); ++i) {
    SDB_ASSERT(doc_limits::valid(docs[i]));
    const uint32_t row = docs[i];
    const auto at = out_offset + i;
    if (!FetchPoint(reader, row, out, at) || !strings) {
      continue;
    }
    auto& value = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(out)[at];
    if (!value.IsInlined()) {
      value = duckdb::StringVector::CopyBlob(out, value);
    }
  }
}

void ColumnReader::PointReader::FetchBlock(OpenBlock& block,
                                           duckdb::Vector& out,
                                           const duckdb::SelectionVector& sel,
                                           duckdb::idx_t offset) {
  FetchSegmentRows(*block.segment, block.state, _local.data(), _local.size(),
                   out, sel, offset);
  if (!BorrowsBlockStrings(*block.segment)) {
    return;
  }
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(out);
  for (size_t k = 0; k < _local.size(); ++k) {
    auto& value = data[offset + sel.get_index(k)];
    if (!value.IsInlined()) {
      value = duckdb::StringVector::CopyBlob(out, value);
    }
  }
}

void ColumnReader::PointReader::FetchBlocks(Blocks& blocks,
                                            std::span<const doc_id_t> docs,
                                            duckdb::Vector& out,
                                            duckdb::idx_t out_offset) {
  for (size_t i = 0; i < docs.size();) {
    const uint32_t first = docs[i];
    auto& block = Block(blocks, first);
    const uint64_t begin = blocks.window.begin;
    const uint64_t end = blocks.window.end;
    _local.clear();
    const auto most = std::min<size_t>(docs.size(), i + STANDARD_VECTOR_SIZE);
    auto j = i;
    for (; j < most; ++j) {
      const uint32_t row = docs[j];
      if (row >= end) {
        break;
      }
      _local.push_back(row - begin);
    }
    FetchBlock(block, out, *duckdb::FlatVector::IncrementalSelectionVector(),
               out_offset + i);
    i = j;
  }
}

void ColumnReader::PointReader::FetchStoredRows(std::span<const doc_id_t> docs,
                                                duckdb::Vector& out,
                                                duckdb::idx_t out_offset) {
  SDB_ASSERT(out_offset + docs.size() <= STANDARD_VECTOR_SIZE);
  SDB_ASSERT(docs.empty() || doc_limits::valid(docs.front()));
  SDB_ASSERT(absl::c_adjacent_find(docs, std::greater_equal<>{}) == docs.end());
  auto& mask = duckdb::FlatVector::ValidityMutable(out);
  auto count = docs.size();
  for (size_t i = 0; i < count; ++i) {
    mask.SetValid(out_offset + i);
  }
  const uint64_t stored = _reader->RowCount();
  while (count != 0 && static_cast<uint32_t>(docs[count - 1]) >= stored) {
    mask.SetInvalid(out_offset + --count);
  }
  docs = docs.first(count);
  if (!_validity.reader) {
    FetchBlocks(_data, docs, out, out_offset);
    return;
  }
  FetchBlocks(_validity, docs, out, out_offset);
  _fetched.clear();
  for (size_t i = 0; i < count; ++i) {
    if (mask.RowIsValid(out_offset + i)) {
      _fetched.push_back(i);
    }
  }
  if (_fetched.size() == count) {
    FetchBlocks(_data, docs, out, out_offset);
    return;
  }
  auto& sel = column_internal::Allocated(_sel);
  for (size_t i = 0; i < _fetched.size();) {
    const uint32_t first = docs[_fetched[i]];
    auto& block = Block(_data, first);
    const uint64_t begin = _data.window.begin;
    const uint64_t end = _data.window.end;
    _local.clear();
    auto j = i;
    for (; j < _fetched.size(); ++j) {
      const uint32_t row = docs[_fetched[j]];
      if (row >= end) {
        break;
      }
      sel.set_index(_local.size(), out_offset + _fetched[j]);
      _local.push_back(row - begin);
    }
    FetchBlock(block, out, sel, 0);
    i = j;
  }
}

bool ColumnReader::PointReader::ValidStored(uint64_t row,
                                            duckdb::Vector& scratch) {
  if (row >= _reader->RowCount()) {
    return false;
  }
  if (!_validity.reader) {
    return true;
  }
  auto& valid = duckdb::FlatVector::ValidityMutable(scratch);
  valid.SetValid(0);
  FetchOne(_validity, row, scratch, 0);
  return valid.RowIsValid(0);
}

}  // namespace irs
