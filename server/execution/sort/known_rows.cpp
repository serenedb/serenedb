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

#include "server/execution/sort/known_rows.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <functional>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/select.hpp"

namespace irs {

void KnownRows::Add(TrackedVector<Point>& points) {
  if (points.empty()) {
    return;
  }
  _first.Update([&](FirstRows& first) { AddTo(first, points); },
                [&](FirstRows& first, FirstRows& waiting) {
                  if (first.points.size() < waiting.points.size()) {
                    std::swap(first, waiting);
                  }
                  AddTo(first, waiting.points);
                });
}

void KnownRows::AddTo(FirstRows& first, TrackedVector<Point>& points) {
  constexpr size_t kBoundsPerLimit = 64;
  for (Point& point : points) {
    AddTo(first, point);
  }
  points.clear();
  if (first.rows >= _limit && first.unpublished > _limit / kBoundsPerLimit) {
    first.unpublished = 0;
    _boundary.Update(duckdb::string_t{first.points.front().key});
  }
}

void KnownRows::AddTo(FirstRows& first, Point& point) const {
  if (first.rows >= _limit && point.key >= first.points.front().key) {
    return;
  }
  first.unpublished += point.rows;
  first.rows += point.rows;
  first.points.push_back(std::move(point));
  const auto comes_first = [](const Point& lhs, const Point& rhs) {
    return lhs.key < rhs.key;
  };
  absl::c_push_heap(first.points, comes_first);
  while (first.rows - first.points.front().rows >= _limit) {
    absl::c_pop_heap(first.points, comes_first);
    first.rows -= first.points.back().rows;
    first.points.pop_back();
  }
}

std::span<ordering::WordRow> BatchKeys::Load(const duckdb::DataChunk& rows,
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

std::span<ordering::WordRow> BatchKeys::SelectFirst(
  const duckdb::DataChunk& rows) {
  const auto items = Load(rows, 0);
  if (items.size() <= _limit) {
    return items;
  }
  ordering::SelectRows(items.data(), items.size(), _limit - 1,
                       _keys.SortKeys());
  return items.first(_limit);
}

std::string BatchKeys::LastKey(const duckdb::DataChunk& rows) {
  const auto items = Load(rows, 0);
  const auto last = absl::c_max_element(items, Less());
  return _columns.SortKeyOf(rows, last->row);
}

double BatchKeys::PartUpTo(const duckdb::DataChunk& rows,
                           double quantile_of_others,
                           std::span<const uint8_t> are_asked) {
  const auto items = Load(rows, 0);
  const auto first_asked = absl::c_partition(
    items, [&](const auto& item) { return are_asked[item.row] == 0; });
  const auto others = items.first(first_asked - items.begin());
  const auto asked = items.subspan(others.size());
  if (others.empty() || asked.empty()) {
    return 0;
  }
  const auto rank =
    std::min(static_cast<size_t>(quantile_of_others *
                                 static_cast<double>(others.size())),
             others.size() - 1);
  ordering::SelectRows(others.data(), others.size(), rank, _keys.SortKeys());
  const auto up_to = absl::c_count_if(
    asked, [&, is_less = Less()](const ordering::WordRow& item) {
      return !is_less(others[rank], item);
    });
  return static_cast<double>(up_to) / static_cast<double>(asked.size());
}

void BatchKeys::Split(std::span<ordering::WordRow> rows,
                      std::span<const size_t> ranks) const {
  ordering::SelectEach(rows.data(), rows.size(), ranks, _keys.SortKeys());
}

void BatchKeys::HashKeys(const duckdb::DataChunk& rows,
                         duckdb::Vector& hashes) const {
  std::vector<duckdb::column_t> columns;
  std::vector<duckdb::LogicalType> types;
  for (const auto& key : _columns.Keys()) {
    columns.push_back(key.column);
    types.push_back(rows.data[key.column].GetType());
  }
  duckdb::DataChunk keys;
  keys.InitializeEmpty(types);
  keys.ReferenceColumns(rows, columns);
  keys.Hash(hashes);
  hashes.Flatten();
}

std::span<const ordering::WordRow> BatchKeys::RowsOfFirstGroups(
  const duckdb::DataChunk& rows) {
  constexpr size_t kMostRowsPerGroup = 8;
  const auto items = Load(rows, 0);
  const auto keys = _keys.SortKeys();
  DifferentKeys groups;
  groups.Start(items.size());
  std::optional<duckdb::Vector> hashes;
  std::span<const duckdb::hash_t> hash_of;
  size_t size = 0;
  for (size_t window = _limit + 1;
       size != items.size() && size < kMostRowsPerGroup * _limit; window *= 2) {
    const auto rest = items.subspan(size);
    const auto next = rest.first(std::min(window, items.size()) - size);
    ordering::SelectRows(rest.data(), rest.size(), next.size() - 1, keys);
    for (const ordering::WordRow& item : next) {
      groups.Add(hashes ? hash_of[item.row] : item.word);
    }
    size += next.size();
    if (groups.Count() <= _limit && !hashes && !keys.LastForAll(0)) {
      HashKeys(rows, hashes.emplace(duckdb::LogicalType::HASH));
      hash_of = {duckdb::FlatVector::GetData<duckdb::hash_t>(*hashes),
                 rows.size()};
      groups.Start(items.size());
      for (const auto hash : hash_of) {
        groups.Add(hash);
      }
      if (groups.Count() <= _limit) {
        return items;
      }
      groups.Start(items.size());
      for (const ordering::WordRow& item : items.first(size)) {
        groups.Add(hash_of[item.row]);
      }
    }
    if (groups.Count() > _limit) {
      const auto after = std::partition(
        items.begin() + size, items.end(),
        [is_less = keys.LessFrom(0), last = items[size - 1]](
          const ordering::WordRow& item) { return !is_less(last, item); });
      return {items.begin(), after};
    }
  }
  return items;
}

TrackedVector<duckdb::sel_t> BatchKeys::SortFirst(
  const duckdb::DataChunk& rows, size_t begin, ordering::StopCheck check_stop) {
  const auto items = Load(rows, begin);
  const auto keys = _keys.SortKeys();
  const size_t count = std::min(items.size(), _limit);
  const bool is_in_order =
    absl::c_adjacent_find(
      items, [](const ordering::WordRow& lhs, const ordering::WordRow& rhs) {
        return lhs.word >= rhs.word;
      }) == items.end();
  if (!is_in_order && count != items.size()) {
    ordering::SelectRows(items.data(), items.size(), count - 1, keys);
  }
  const auto sorted =
    is_in_order ? items.first(count) : _items.Sort(count, keys, check_stop);
  TrackedVector<duckdb::sel_t> order;
  order.reserve(count);
  for (const ordering::WordRow& item : sorted) {
    order.push_back(static_cast<duckdb::sel_t>(item.row));
  }
  return order;
}

}  // namespace irs
