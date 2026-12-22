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

#include <span>
#include <string>
#include <utility>

namespace irs {

BoundedRows::BoundedRows(duckdb::Allocator& allocator, const KeyedRows& columns,
                         size_t threads, KnownRows& known)
  : _allocator{allocator},
    _columns{columns},
    _known{known},
    _batch_rows{
      BatchRows(known.Limit(), threads, STANDARD_VECTOR_SIZE, size_t{1} << 16)},
    _sorter{columns, known.Limit(), known.Limit()} {}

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
  if (_sorted == _rows.size()) {
    return;
  }
  auto batch = _sorter.Sort(_rows, _sorted);
  batch.AddPoints(_points, &std::span<const duckdb::sel_t>::size);
  _known.Add(_points);
  _batches.push_back(std::move(batch));
  _sorted = _rows.size();
}

size_t BoundedRows::DropRows() {
  std::string last;
  const bool is_bounded = _known.Boundary().Get(last);
  size_t left = 0;
  for (auto& batch : _batches) {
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
  std::erase_if(_batches, [](const auto& batch) { return batch.rows.empty(); });
  return left;
}

void BoundedRows::Compact(size_t left) {
  duckdb::SelectionVector kept{left};
  size_t row = 0;
  for (auto& batch : _batches) {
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
