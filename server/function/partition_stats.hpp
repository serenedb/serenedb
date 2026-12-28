////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <vector>

#include "iresearch/types/column_index.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/storage_index.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optionally_owned_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

//! How a table is partitioned by a given set of columns
enum class TablePartitionInfo : uint8_t {
  NOT_PARTITIONED,  // the table is not partitioned by the given set of columns
  SINGLE_VALUE_PARTITIONS,  // each partition has exactly one unique value (e.g.
                            // bounds = [1,1][2,2][3,3])
  OVERLAPPING_PARTITIONS,   // the partitions overlap **only** at the boundaries
                            // (e.g. bounds = [1,2][2,3][3,4]
  DISJOINT_PARTITIONS,      // the partitions are disjoint (e.g. bounds =
                            // [1,2][3,4][5,6])
};

enum class CountType {
  COUNT_EXACT,
  COUNT_APPROXIMATE,
};

struct PartitionRowGroup {
  virtual ~PartitionRowGroup() = default;
  virtual optionally_owned_ptr<const BaseStatistics> GetColumnStatistics(
    const StorageIndex& storage_index) = 0;
  virtual bool MinMaxIsExact(const StorageIndex& storage_index) = 0;
};

struct PartitionStatistics {
  //! The row id start
  optional_idx row_start = 0;
  //! The amount of rows in the partition
  idx_t count = 0;
  //! Whether or not the count is exact or approximate
  CountType count_type = CountType::COUNT_APPROXIMATE;
  //! Optional accessor for row group statistics
  std::shared_ptr<PartitionRowGroup> partition_row_group;
};

}  // namespace duckdb
