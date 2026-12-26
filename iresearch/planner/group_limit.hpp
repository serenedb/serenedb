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

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"

namespace duckdb {

struct GroupLimit {
  static constexpr idx_t MIN_GROUPS_PER_KEPT_GROUP = 4;

  optional_idx limit;
  std::vector<idx_t> columns;
  std::vector<OrderModifiers> order;
  std::shared_ptr<DynamicFilterData> filter;
  idx_t filter_column = 0;
  idx_t filter_groups = 0;
  bool filter_counts_nulls = false;
  bool drops_most_groups = false;

  void AddColumn(idx_t column, OrderType order_type,
                 OrderByNullType null_type) {
    if (!absl::c_linear_search(columns, column)) {
      columns.push_back(column);
      order.emplace_back(order_type, null_type);
    }
  }
  bool RanksByAggregate(idx_t group_count) const {
    return absl::c_any_of(columns,
                          [&](idx_t column) { return column >= group_count; });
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
