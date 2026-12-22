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

#include "iresearch/common/sorting/bounded_rows.hpp"

#include <absl/algorithm/container.h>

#include <string>
#include <utility>

namespace irs {
namespace {

size_t BatchRows(size_t limit, size_t threads) {
  constexpr size_t kMost = size_t{1} << 16;
  return std::clamp<size_t>(limit / (2 * threads), STANDARD_VECTOR_SIZE, kMost);
}

}  // namespace

BoundedRows::BoundedRows(duckdb::Allocator& allocator, const KeyedRows& columns,
                         size_t limit, size_t threads,
                         duckdb::SortKeyBoundary& boundary)
  : _allocator{allocator},
    _columns{columns},
    _limit{limit},
    _batch_rows{BatchRows(limit, threads)},
    _boundary{boundary},
    _keys{columns.KeyTypes(), columns.KeyModifiers(), columns.KeyRanges()} {}

void BoundedRows::Add(const duckdb::DataChunk& rows) {
  if (_rows.ColumnCount() == 0) {
    _rows.Initialize(_allocator, _columns.Types());
  }
  _rows.Append(rows, duckdb::VectorAppendMode::ALLOW_RESIZE);
  if (_rows.size() - _sorted < _batch_rows) {
    return;
  }
  SortBatch();
  if (const size_t left = DropRows(); 2 * left <= _rows.size()) {
    Compact(left);
  }
}

void BoundedRows::SortBatch() {
  constexpr size_t kQuantiles = 16;
  const size_t count = _rows.size() - _sorted;
  if (count == 0) {
    return;
  }
  const auto columns = _columns.Keys();
  for (size_t i = 0; i < columns.size(); ++i) {
    _keys.Set(i, _rows.data[columns[i].column]);
  }
  const auto keys = _keys.SortKeys();
  ordering::WordRow* const items = _items.Start(count);
  for (size_t i = 0; i < count; ++i) {
    items[i].row = _sorted + i;
  }
  keys.Load(items, count, 0);

  Batch& batch = _batches.emplace_back();
  batch.rows.reserve(count);
  for (const ordering::WordRow& item : _items.Sort(count, keys)) {
    batch.rows.push_back(static_cast<duckdb::sel_t>(item.row));
  }
  const auto add_quantile = [&](size_t row) {
    batch.quantiles.push_back(
      {_columns.SortKeyOf(_rows, batch.rows[row]), row});
  };
  const size_t step = std::max<size_t>(count / kQuantiles, 1);
  for (size_t row = 0; row < count - 1; row += step) {
    add_quantile(row);
  }
  add_quantile(count - 1);
  _boundary.Contribute(batch.quantiles, _limit);
  _sorted = _rows.size();
}

size_t BoundedRows::DropRows() {
  std::string last;
  const bool is_bounded = _boundary.Get(last);
  size_t left = 0;
  for (Batch& batch : _batches) {
    auto& quantiles = batch.quantiles;
    const auto behind = absl::c_find_if(quantiles, [&](const auto& quantile) {
      return is_bounded && quantile.key > last;
    });
    if (behind != quantiles.end()) {
      batch.rows.resize(behind->row);
      quantiles.erase(behind, quantiles.end());
    }
    left += batch.rows.size();
  }
  std::erase_if(_batches, [](const Batch& batch) { return batch.rows.empty(); });
  return left;
}

void BoundedRows::Compact(size_t left) {
  duckdb::SelectionVector kept{left};
  size_t row = 0;
  for (Batch& batch : _batches) {
    for (duckdb::sel_t& at : batch.rows) {
      kept.set_index(row, at);
      at = static_cast<duckdb::sel_t>(row++);
    }
  }
  duckdb::DataChunk rows;
  rows.Initialize(
    _allocator, _columns.Types(),
    duckdb::NextPowerOfTwo(std::max<size_t>(left, STANDARD_VECTOR_SIZE)));
  rows.Append(_rows, kept, left);
  _rows.Move(rows);
  _sorted = left;
}

}  // namespace irs
