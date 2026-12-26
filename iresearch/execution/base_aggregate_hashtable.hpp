//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/base_aggregate_hashtable.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"

namespace duckdb {
class BufferManager;

class BaseAggregateHashTable {
public:
	BaseAggregateHashTable(ClientContext &context, Allocator &allocator, const std::vector<AggregateObject> &aggregates,
	                       std::vector<LogicalType> payload_types);
	virtual ~BaseAggregateHashTable() = default;

protected:
	static constexpr idx_t MAX_DICTIONARY_SIZE_THRESHOLD = 20000;

	static bool AllAggregatesClustered(const std::vector<AggregateObject> &aggregates);
	static idx_t CountAggregatesClustered(const std::vector<AggregateObject> &aggregates);
	void UpdateOneGroup(RowOperationsState &row_state, uintptr_t address, idx_t count, DataChunk &payload,
	                    const std::vector<idx_t> *filter, bool all_clustered);

	Allocator &allocator;
	BufferManager &buffer_manager;
	//! A helper for managing offsets into the data buffers
	std::shared_ptr<TupleDataLayout> layout_ptr;
	//! The types of the payload columns stored in the hashtable
	std::vector<LogicalType> payload_types;
	//! Intermediate structures and data for aggregate filters
	AggregateFilterDataSet filter_set;
	Vector group_address;
};

} // namespace duckdb
