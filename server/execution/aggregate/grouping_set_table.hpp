//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/grouping_set_table.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/operator_states.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/progress_data.hpp"
#include "server/parser/group_by_node.hpp"

namespace duckdb {

class GroupingSetTable {
public:
	GroupingSetTable(GroupingSet &grouping_set, const GroupedAggregateData &op, TupleDataValidityType group_validity);

	std::unique_ptr<GroupedAggregateHashTable> CreateHT(ClientContext &context, const idx_t capacity,
	                                               const idx_t radix_bits) const;
	std::shared_ptr<TupleDataLayout> GetLayoutPtr() const;
	const TupleDataLayout &GetLayout() const;
	std::vector<LogicalType> ScanChunkTypes() const;
	void PopulateOutput(DataChunk &scan_chunk, DataChunk &chunk) const;

public:
	GroupingSet &grouping_set;
	//! The indices specified in the groups_count that do not appear in the grouping_set
	std::vector<idx_t> null_groups;
	const GroupedAggregateData &op;
	std::vector<LogicalType> group_types;
	//! The GROUPING values that belong to this hash table
	std::vector<Value> grouping_values;
	//! Whether there are no NULLs in the groups
	const TupleDataValidityType group_validity;

protected:
	void PopulateGroupChunk(DataChunk &group_chunk, DataChunk &input_chunk) const;

private:
	void SetGroupingValues();

	std::shared_ptr<TupleDataLayout> layout_ptr;
};

} // namespace duckdb
