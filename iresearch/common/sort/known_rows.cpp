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

#include "iresearch/common/sorting/known_rows.hpp"

#include <algorithm>
#include <mutex>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/select.hpp"

namespace irs {

void KnownRows::Add(std::vector<Point>& points) {
  if (points.empty()) {
    return;
  }
  if (const std::unique_lock guard{_mutex, std::try_to_lock}) {
    Take(points);
    if (_rows >= (_bound.empty() ? _limit : _limit + _limit / 8)) {
      Tighten();
    }
  }
}

void KnownRows::Take(std::vector<Point>& points) {
  for (Point& point : points) {
    if (_bound.empty() || point.key < _bound) {
      _rows += point.rows;
      _points.push_back(std::move(point));
    }
  }
  points.clear();
}

void KnownRows::Tighten() {
  const auto by_key = [](const Point& lhs, const Point& rhs) {
    return lhs.key < rhs.key;
  };
  const auto added = _points.begin() + _sorted;
  std::sort(added, _points.end(), by_key);
  std::inplace_merge(_points.begin(), added, _points.end(), by_key);
  JoinPoints();
  while (_rows - _points.back().rows >= _limit) {
    _rows -= _points.back().rows;
    _points.pop_back();
  }
  _sorted = _points.size();
  _bound = _points.back().key;
  _boundary.Update(duckdb::string_t{_bound});
}

void KnownRows::JoinPoints() {
  constexpr size_t kPointsPerLimit = 128;
  size_t last = 0;
  for (size_t i = 1; i < _points.size(); ++i) {
    if (_points[last].rows + _points[i].rows <= _limit / kPointsPerLimit) {
      _points[i].rows += _points[last].rows;
    } else {
      ++last;
    }
    if (last != i) {
      _points[last] = std::move(_points[i]);
    }
  }
  _points.resize(last + 1);
}

void KnownRows::Reset() {
  const absl::MutexLock guard{_mutex};
  _points.clear();
  _sorted = 0;
  _rows = 0;
  _bound.clear();
}

SortedBatch BatchSorter::Sort(const duckdb::DataChunk& rows, size_t begin) {
  constexpr size_t kQuantiles = 16;
  SDB_ASSERT(begin < rows.size());
  const auto columns = _columns.Keys();
  for (size_t i = 0; i < columns.size(); ++i) {
    _keys.Set(i, rows.data[columns[i].column]);
  }
  const auto keys = _keys.SortKeys();
  size_t count = rows.size() - begin;
  ordering::WordRow* const items = _items.Start(count);
  for (size_t i = 0; i < count; ++i) {
    items[i].row = begin + i;
  }
  keys.Load(items, count, 0);

  SortedBatch batch;
  if (count >= _limit) {
    ordering::SelectRows(items, count, _limit - 1, keys);
    batch.bound = _columns.SortKeyOf(rows, items[_limit - 1].row);
    count = _limit;
  }
  if (count > _most_rows) {
    ordering::SelectRows(items, count, _most_rows - 1, keys);
    count = _most_rows;
  }
  batch.rows.reserve(count);
  for (const ordering::WordRow& item : _items.Sort(count, keys)) {
    batch.rows.push_back(static_cast<duckdb::sel_t>(item.row));
  }
  const auto add_quantile = [&](size_t row) {
    batch.quantiles.push_back({_columns.SortKeyOf(rows, batch.rows[row]), row});
  };
  const size_t step = (count + kQuantiles - 1) / kQuantiles;
  for (size_t row = 0; row < count - 1; row += step) {
    add_quantile(row);
  }
  add_quantile(count - 1);
  return batch;
}

}  // namespace irs
