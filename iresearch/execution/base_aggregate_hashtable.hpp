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
	BaseAggregateHashTable(ClientContext &context, irs::TrackedAllocator<> allocator, const std::vector<AggregateObject> &aggregates,
	                       std::vector<LogicalType> payload_types);
	virtual ~BaseAggregateHashTable() {
	}

protected:
	static bool AllAggregatesClustered(const std::vector<AggregateObject> &aggregates);
	static idx_t CountAggregatesClustered(const std::vector<AggregateObject> &aggregates);

	irs::TrackedAllocator<> allocator;
	BufferManager &buffer_manager;
	//! A helper for managing offsets into the data buffers
	std::shared_ptr<TupleDataLayout> layout_ptr;
	//! The types of the payload columns stored in the hashtable
	std::vector<LogicalType> payload_types;
	//! Intermediate structures and data for aggregate filters
	AggregateFilterDataSet filter_set;
};

} // namespace duckdb
