//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/partition_stats.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/optionally_owned_ptr.hpp"
#include "iresearch/common/column_index.hpp"
#include "iresearch/storage/storage_index.hpp"

namespace duckdb {

//! How a table is partitioned by a given set of columns
enum class TablePartitionInfo : uint8_t {
	NOT_PARTITIONED,         // the table is not partitioned by the given set of columns
	SINGLE_VALUE_PARTITIONS, // each partition has exactly one unique value (e.g. bounds = [1,1][2,2][3,3])
	OVERLAPPING_PARTITIONS,  // the partitions overlap **only** at the boundaries (e.g. bounds = [1,2][2,3][3,4]
	DISJOINT_PARTITIONS      // the partitions are disjoint (e.g. bounds = [1,2][3,4][5,6])
};

enum class CountType { COUNT_EXACT, COUNT_APPROXIMATE };

struct PartitionRowGroup {
	virtual ~PartitionRowGroup() = default;
	virtual optionally_owned_ptr<const BaseStatistics> GetColumnStatistics(const StorageIndex &storage_index) = 0;
	virtual bool MinMaxIsExact(const StorageIndex &storage_index) = 0;
	//! Whether this row group has data that has not been durably checkpointed/flushed yet.
	virtual bool HasPendingWrites() = 0;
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

} // namespace duckdb
