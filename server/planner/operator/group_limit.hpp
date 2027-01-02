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

#pragma once

#include <absl/algorithm/container.h>

#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"

namespace duckdb {

struct GroupLimit {
  optional_idx limit;
  std::vector<idx_t> columns;
  std::vector<OrderModifiers> order;
  std::shared_ptr<DynamicFilterData> filter;
  idx_t filter_column = 0;
  idx_t cost_above_scan = 0;
  bool by_hash = false;
  bool keys_in_order = false;
  bool needs_order = false;
  bool stays_above = false;
  bool is_ordered = false;
  optional_idx split_column;

  void AddColumn(idx_t column, OrderType order_type,
                 OrderByNullType null_type) {
    if (!absl::c_linear_search(columns, column)) {
      columns.push_back(column);
      order.emplace_back(order_type, null_type);
    }
  }
  void RemoveGroup(idx_t group) {
    is_ordered &= filter_column != group;
    const auto move_up = [&](idx_t& column) { column -= column > group; };
    absl::c_for_each(columns, move_up);
    move_up(filter_column);
    if (split_column.IsValid()) {
      split_column =
        split_column.GetIndex() - (split_column.GetIndex() > group);
    }
  }
  bool LeadsByGroup(idx_t group_count) const {
    return by_hash || (!columns.empty() && columns[0] < group_count);
  }
  bool RanksByAggregate(idx_t group_count) const {
    return absl::c_any_of(columns,
                          [&](idx_t column) { return column >= group_count; });
  }
  bool TakesFirstGroups() const {
    return limit.IsValid() && columns.empty() && !by_hash;
  }
  bool MayTakeFirstGroups() const { return !needs_order && !keys_in_order; }
  double SavedWork() const {
    static constexpr double COST_PER_NANOSECOND = 8;
    return filter ? static_cast<double>(cost_above_scan) / COST_PER_NANOSECOND
                  : 0;
  }
  optional_idx FilterColumn() const {
    return filter ? optional_idx(filter_column) : optional_idx();
  }
  std::vector<idx_t> KeyColumns(idx_t group_count) const {
    auto result = columns;
    for (idx_t column = 0; column < group_count; column++) {
      if (!absl::c_linear_search(result, column)) {
        result.push_back(column);
      }
    }
    return result;
  }
  std::vector<OrderModifiers> KeyOrder(idx_t column_count) const {
    auto result = order;
    while (result.size() < column_count) {
      result.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST);
    }
    return result;
  }
};

}  // namespace duckdb
