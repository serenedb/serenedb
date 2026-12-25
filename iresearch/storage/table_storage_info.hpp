//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table_storage_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/column_segment_info_scan_type.hpp"
#include "iresearch/common/enums/constraint_check_mode.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/storage/storage_info.hpp"

namespace duckdb {

//! Column segment information
struct ColumnSegmentInfo {
	idx_t row_group_index;
	idx_t column_id;
	std::string column_path;
	idx_t segment_idx;
	std::string segment_type;
	idx_t segment_start;
	idx_t segment_count;
	idx_t segment_size = 0;
	std::string compression_type;
	Value segment_stats;
	bool has_updates;
	bool persistent;
	block_id_t block_id;
	std::vector<block_id_t> additional_blocks;
	idx_t block_offset;
	std::string segment_info;
};

//! The position of a scan over the column segment info of a table
struct ColumnSegmentInfoScanState {
	idx_t position = 0;
	ColumnSegmentInfoScanOptions options;
};

//! Additional index information for tables
struct IndexInfo {
	bool is_unique;
	bool is_primary;
	bool is_foreign;
	ConstraintCheckMode check_mode = ConstraintCheckMode::DEFAULT;
	irs::containers::NodeHashSet<column_t> column_set;
	bool removal_needs_column_values = true;
};

//! Table storage information
class TableStorageInfo {
public:
	//! The (estimated) cardinality of the table
	optional_idx cardinality;
	//! Info of the indexes of a table
	std::vector<IndexInfo> index_info;
};

} // namespace duckdb
