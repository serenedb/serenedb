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

#include <functional>
#include <span>

#include "iresearch/common/optionally_owned_ptr.hpp"
#include "iresearch/function/partition_stats.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/table/row_group_order_options.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/tracked.hpp"

namespace duckdb {

using RowGroupOrderKey = irs::ordering::InlineWords<3>;

struct RowGroupOrderKeys {
  static RowGroupOrderKey Get(const BaseStatistics& stats,
                              OrderByStatistics order_by, OrderType order_type,
                              OrderByNullType null_order);
  static RowGroupOrderKey Get(const Value& value, OrderType order_type,
                              OrderByNullType null_order);
  static RowGroupOrderKey Null(OrderByNullType null_order);
  static bool IsNull(const RowGroupOrderKey& key, OrderByNullType null_order);
  static bool HoldValuesOf(const LogicalType& type);
  static Value ValueOf(const RowGroupOrderKey& key, const LogicalType& type,
                       OrderType order_type, OrderByNullType null_order);
  static Value ValueBehind(const RowGroupOrderKey& key, const LogicalType& type,
                           OrderType order_type, OrderByNullType null_order);
};

struct OffsetPruningResult {
  idx_t offset_remainder;
  idx_t pruned_row_group_count;
  idx_t leading_null_group_offset;
};

class RowGroupReorderer {
 public:
  //! The number of rows a scan reads from one of its partitions - asked only
  //! for some of them, as it can be costly
  using PartitionRowCount = std::function<idx_t(idx_t partition)>;
  struct PartitionOrderStatistics {
    optionally_owned_ptr<const BaseStatistics> stats;
    bool min_max_is_exact = false;
  };

  //! The partitions (row groups) of a scan in the order the options ask for,
  //! without those OFFSET pruning skipped and those the row limit makes
  //! unnecessary. statistics[i] holds the statistics of the order column in
  //! partition i, nullptr when they are unknown
  static irs::TrackedVector<idx_t> OrderPartitions(
    const RowGroupOrderOptions& options,
    std::span<const PartitionOrderStatistics> statistics,
    const PartitionRowCount& row_count);

  static OffsetPruningResult GetOffsetAfterPruning(
    OrderByStatistics order_by, OrderType order_type,
    OrderByNullType null_order, const StorageIndex& column_idx,
    idx_t row_offset, bool single_order_key,
    std::span<PartitionStatistics> stats);
};

}  // namespace duckdb
