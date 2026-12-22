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
#include <functional>
#include <mutex>
#include <span>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/ordering/select.hpp"

namespace irs {

void KnownRows::Add(std::vector<Point>& points) {
  constexpr size_t kBoundsPerLimit = 8;
  if (points.empty()) {
    return;
  }
  const std::unique_lock guard{_mutex, std::try_to_lock};
  if (!guard) {
    return;
  }
  for (Point& point : points) {
    Take(point);
  }
  points.clear();
  if (_rows >= _limit && _unpublished > _limit / kBoundsPerLimit) {
    _unpublished = 0;
    _boundary.Update(duckdb::string_t{_points.front().key});
  }
}

void KnownRows::Take(Point& point) {
  _unpublished += point.rows;
  if (_rows >= _limit && point.key >= _points.front().key) {
    return;
  }
  _rows += point.rows;
  _points.push_back(std::move(point));
  std::ranges::push_heap(_points, {}, &Point::key);
  while (_rows - _points.front().rows >= _limit) {
    std::ranges::pop_heap(_points, {}, &Point::key);
    _rows -= _points.back().rows;
    _points.pop_back();
  }
}

void KnownRows::Reset() {
  const absl::MutexLock guard{_mutex};
  _points.clear();
  _rows = 0;
  _unpublished = 0;
}

SortedBatch BatchSorter::Sort(const duckdb::DataChunk& rows, size_t begin,
                              size_t parts) {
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
  const bool is_in_order =
    std::ranges::adjacent_find(items, items + count, std::greater_equal{},
                               &ordering::WordRow::word) == items + count;
  if (count >= _limit) {
    if (!is_in_order) {
      ordering::SelectRows(items, count, _limit - 1, keys);
    }
    batch.bound = _columns.SortKeyOf(rows, items[_limit - 1].row);
    count = _limit;
  }
  const auto sorted =
    is_in_order ? std::span{items, count} : _items.Sort(count, keys);
  batch.rows.reserve(count);
  for (const ordering::WordRow& item : sorted) {
    batch.rows.push_back(static_cast<duckdb::sel_t>(item.row));
  }
  const auto item_of = [&](size_t row) {
    ordering::WordRow item{0, batch.rows[row]};
    keys.Load(&item, 1, 0);
    return item;
  };
  batch.rows_before_last_key =
    is_in_order ? count - 1
                : PartitionIndex(0, count - 1,
                                 [&, last = item_of(count - 1),
                                  is_less = keys.LessFrom(0)](size_t row) {
                                   return is_less(item_of(row), last);
                                 });
  const auto add_quantile = [&](size_t row) {
    batch.quantiles.push_back({_columns.SortKeyOf(rows, batch.rows[row]), row});
  };
  const size_t step = (count + parts - 1) / parts;
  for (size_t row = 0; row < count - 1; row += step) {
    add_quantile(row);
  }
  add_quantile(count - 1);
  return batch;
}

}  // namespace irs
