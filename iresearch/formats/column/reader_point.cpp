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

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/string.hpp"

namespace irs {
namespace {

const ColumnReader* StoredIn(const ColumnReader& column) {
  const auto& stored = column.Patched() ? *column.PatchBase() : column;
  return stored.Type().IsNested() ? stored.Validity() : &stored;
}

}  // namespace

ColumnReader::PointReader::PointReader(const SegmentReader& col_reader,
                                       const ColumnReader& col,
                                       bool random_access,
                                       const ScanColumn& column)
  : _ctx{col_reader, random_access},
    _reader{&col},
    _column{column},
    _stored{col.OnlyStored()},
    _data{StoredIn(col), column},
    _shared{std::make_unique<codecs::SharedScanState>()} {}

ColumnReader::PointReader::OpenBlock& ColumnReader::PointReader::Block(
  uint64_t row) {
  auto& window = _data.window;
  if (row < window.begin || row >= window.end) {
    window = _data.reader->Locate(row, window);
  }
  auto& block = _data.open[window.block];
  block.last_use = ++_uses;
  if (!block.segment) {
    const auto bytes = _data.reader->_segments[window.block].byte_size;
    Evict(bytes);
    block.segment = _data.reader->Open(window.block, _ctx, _data.column);
    block.segment->shared_state = _shared.get();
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

void ColumnReader::PointReader::Fetch(OpenBlock& block,
                                      std::span<const duckdb::idx_t> rows,
                                      duckdb::Vector& out,
                                      duckdb::idx_t out_offset) {
  const auto& segment = *block.segment;
  segment.function.fetch_rows(
    segment, block.state, rows.data(), rows.size(), out,
    *duckdb::FlatVector::IncrementalSelectionVector(), out_offset);
}

bool ColumnReader::PointReader::FetchStored(uint64_t row, duckdb::Vector& out,
                                            duckdb::idx_t out_offset) {
  auto& valid = duckdb::FlatVector::ValidityMutable(out);
  if (row >= _reader->RowCount()) {
    valid.SetInvalid(out_offset);
    return false;
  }
  valid.SetValid(out_offset);
  auto& block = Block(row);
  const duckdb::idx_t local = row - _data.window.begin;
  Fetch(block, {&local, 1}, out, out_offset);
  return valid.RowIsValid(out_offset);
}

void ColumnReader::PointReader::FetchPoints(std::span<const doc_id_t> docs,
                                            duckdb::Vector& out,
                                            duckdb::idx_t out_offset) {
  SDB_ASSERT(out_offset + docs.size() <= STANDARD_VECTOR_SIZE);
  const bool strings =
    out.GetType().InternalType() == duckdb::PhysicalType::VARCHAR;
  for (size_t i = 0; i < docs.size(); ++i) {
    SDB_ASSERT(doc_limits::valid(docs[i]));
    const uint32_t row = docs[i];
    const auto at = out_offset + i;
    if (!_reader->FetchPoint(*this, row, out, at) || !strings) {
      continue;
    }
    auto& value = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(out)[at];
    if (!value.IsInlined()) {
      value = duckdb::StringVector::CopyBlob(out, value);
    }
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
  for (size_t i = 0; i < count;) {
    const uint32_t first = docs[i];
    auto& block = Block(first);
    const auto [index, begin, end] = _data.window;
    _local.clear();
    auto next = i;
    for (; next < count && static_cast<uint32_t>(docs[next]) < end; ++next) {
      _local.push_back(static_cast<uint32_t>(docs[next]) - begin);
    }
    Fetch(block, _local, out, out_offset + i);
    i = next;
  }
}

}  // namespace irs
