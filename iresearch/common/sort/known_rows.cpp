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
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/ordering/select.hpp"
#include "iresearch/utils/ordering/unstable_sort.hpp"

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

std::span<ordering::WordRow> BatchSorter::Load(const duckdb::DataChunk& rows,
                                               size_t begin) {
  SDB_ASSERT(begin < rows.size());
  const auto columns = _columns.Keys();
  for (size_t i = 0; i < columns.size(); ++i) {
    _keys.Set(i, rows.data[columns[i].column]);
  }
  _keys.FitRanges(begin, rows.size());
  const size_t count = rows.size() - begin;
  const std::span items{_items.Start(count), count};
  for (size_t i = 0; i < count; ++i) {
    items[i].row = begin + i;
  }
  _keys.SortKeys().Load(items.data(), count, 0);
  return items;
}

std::span<const ordering::WordRow> BatchSorter::RowsOfFirstGroups(
  const duckdb::DataChunk& rows) {
  const auto items = Load(rows, 0);
  const auto keys = _keys.SortKeys();
  const auto is_less = keys.LessFrom(0);
  size_t groups = 0;
  size_t sorted = 0;
  for (size_t window = _limit + 1; sorted != items.size(); window *= 2) {
    const auto rest = items.subspan(sorted);
    const auto next = rest.first(std::min(window, items.size()) - sorted);
    ordering::SelectRows(rest.data(), rest.size(), next.size() - 1, keys);
    ordering::UnstableSort(next, is_less);
    for (const size_t end = sorted + next.size(); sorted != end; ++sorted) {
      groups += sorted == 0 || is_less(items[sorted - 1], items[sorted]);
      if (groups > _limit) {
        return items.first(sorted);
      }
    }
  }
  return items;
}

SortedBatch BatchSorter::Sort(const duckdb::DataChunk& rows, size_t begin,
                              size_t quantiles,
                              ordering::StopCheck check_stop) {
  const auto loaded = Load(rows, begin);
  ordering::WordRow* const items = loaded.data();
  size_t count = loaded.size();
  const auto keys = _keys.SortKeys();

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
    is_in_order ? std::span{items, count}
                : _items.Sort(count, keys, check_stop);
  batch.rows.reserve(count);
  for (const ordering::WordRow& item : sorted) {
    batch.rows.push_back(static_cast<duckdb::sel_t>(item.row));
  }
  const auto item_of = [&](size_t row) { return keys.ItemOf(batch.rows[row]); };
  batch.rows_before_last_key =
    is_in_order ? count - 1
                : PartitionIndex(
                    0, count - 1,
                    [&, last = item_of(count - 1), is_less = keys.LessFrom(0)](
                      size_t row) { return is_less(item_of(row), last); });
  const auto add_quantile = [&](size_t row) {
    batch.quantiles.push_back({_columns.SortKeyOf(rows, batch.rows[row]), row});
  };
  const size_t step = math::DivCeil64(count, quantiles);
  for (size_t row = 0; row < count - 1; row += step) {
    add_quantile(row);
  }
  add_quantile(count - 1);
  return batch;
}

}  // namespace irs
