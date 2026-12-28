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

#include "iresearch/index/rows_ahead.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/lower_bound.hpp"

namespace irs {

bool InMemory(const duckdb::InputFile& file,
              std::span<const duckdb::FileRange> ranges) noexcept {
  return absl::c_all_of(ranges, [&](const duckdb::FileRange& range) {
    return file.Warm(range.offset, range.size) == range.size;
  });
}

void RowsAhead::Reset() noexcept {
  _file = nullptr;
  _rows = {};
  _bytes = 0;
  _asked = 0;
  _next = std::numeric_limits<uint64_t>::max();
}

void RowsAhead::Start(const duckdb::InputFile& file, RowsToCome rows) {
  _file = &file;
  _rows = std::move(rows);
  _bytes = std::max(_bytes, _rows.bytes);
  _next = std::min(_next, _asked);
}

void RowsAhead::Ask(uint64_t anchor, const duckdb::SelectionVector& sel,
                    duckdb::idx_t rows, CollectBlocks collect) {
  SDB_ASSERT(rows != 0);
  _extents.clear();
  const auto row_of = [&](duckdb::idx_t i) {
    return anchor + sel.get_index(i);
  };
  const auto last = row_of(rows - 1);
  const bool asked = last < _asked;
  for (duckdb::idx_t i = 0; last >= _asked;) {
    i = GallopIndex(i, rows, [&](size_t k) { return row_of(k) < _asked; });
    _asked = collect(row_of(i), _extents);
    SDB_ASSERT(_asked > row_of(i));
  }
  _next = _asked;
  if (!asked && InMemory(*_file, _extents)) {
    return;
  }
  uint64_t bytes = 0;
  size_t listed = 0;
  const auto measure = [&] {
    for (; listed != _extents.size(); ++listed) {
      bytes += _extents[listed].size;
    }
    return bytes;
  };
  const auto budget = measure() + _bytes;
  while (_asked < _rows.end && measure() < budget) {
    if (budget - bytes > _bytes / 2) {
      _next = _asked;
    }
    auto row = _asked;
    if (!_rows.next(row)) {
      _rows.end = 0;
      break;
    }
    _asked = row < _rows.end ? collect(row, _extents) : _rows.end;
  }
  if (_asked >= _rows.end) {
    _next = _asked;
  }
  _bytes = std::min(_rows.max_bytes, std::max(2 * _bytes, bytes));
  _file->Prefetch(_extents);
}

}  // namespace irs
