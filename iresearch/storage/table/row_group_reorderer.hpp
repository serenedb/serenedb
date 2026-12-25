//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/row_group_reorderer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optionally_owned_ptr.hpp"
#include "iresearch/function/partition_stats.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/table/row_group_order_options.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"

#include <functional>

namespace duckdb {

using RowGroupOrderKey = irs::ordering::InlineWords<3>;

struct RowGroupOrderKeys {
	static RowGroupOrderKey Get(const BaseStatistics &stats, OrderByStatistics order_by, OrderType order_type,
	                            OrderByNullType null_order);
	static RowGroupOrderKey Get(const Value &value, OrderType order_type, OrderByNullType null_order);
	static RowGroupOrderKey Null(OrderByNullType null_order);
	static bool IsNull(const RowGroupOrderKey &key, OrderByNullType null_order);
	static bool HoldValuesOf(const LogicalType &type);
	static Value ValueOf(const RowGroupOrderKey &key, const LogicalType &type, OrderType order_type,
	                     OrderByNullType null_order);
	static Value ValueBehind(const RowGroupOrderKey &key, const LogicalType &type, OrderType order_type,
	                         OrderByNullType null_order);
};

struct OffsetPruningResult {
	idx_t offset_remainder;
	idx_t pruned_row_group_count;
	idx_t leading_null_group_offset;
};

class RowGroupReorderer {
public:
	//! The number of rows a scan reads from one of its partitions - asked only for some of them, as it can be costly
	using PartitionRowCount = std::function<idx_t(idx_t partition)>;
	struct PartitionOrderStatistics {
		optionally_owned_ptr<const BaseStatistics> stats;
		bool min_max_is_exact = false;
	};

	//! The partitions (row groups) of a scan in the order the options ask for, without those OFFSET pruning skipped
	//! and those the row limit makes unnecessary. statistics[i] holds the statistics of the order column in partition
	//! i, nullptr when they are unknown
	static std::vector<idx_t> OrderPartitions(const RowGroupOrderOptions &options,
	                                     const std::vector<PartitionOrderStatistics> &statistics,
	                                     const PartitionRowCount &row_count);

	static OffsetPruningResult GetOffsetAfterPruning(OrderByStatistics order_by, OrderType order_type,
	                                                 OrderByNullType null_order, const StorageIndex &column_idx,
	                                                 idx_t row_offset, bool single_order_key,
	                                                 std::vector<PartitionStatistics> &stats);
};

} // namespace duckdb
