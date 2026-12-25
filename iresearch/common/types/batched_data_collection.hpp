//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/batched_data_collection.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <map>
#include "iresearch/common/types/column/column_data_collection.hpp"

namespace duckdb {

class BufferManager;
class ClientContext;

using batch_map_t = std::map<idx_t, std::unique_ptr<ColumnDataCollection>>;
using batch_iterator_t = typename batch_map_t::iterator;

struct BatchedChunkIteratorRange {
	batch_iterator_t begin;
	batch_iterator_t end;
};

struct BatchedChunkScanState {
	BatchedChunkIteratorRange range;
	ColumnDataScanState scan_state;
};

//!  A BatchedDataCollection holds a number of data entries that are partitioned by batch index
//! Scans over a BatchedDataCollection are ordered by batch index
class BatchedDataCollection {
public:
	DUCKDB_API
	BatchedDataCollection(ClientContext &context, std::vector<LogicalType> types,
	                      ColumnDataAllocatorType allocator_type = ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR,
	                      ColumnDataCollectionLifetime lifetime = ColumnDataCollectionLifetime::REGULAR);
	DUCKDB_API
	BatchedDataCollection(ClientContext &context, std::vector<LogicalType> types, batch_map_t batches,
	                      ColumnDataAllocatorType allocator_type = ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR,
	                      ColumnDataCollectionLifetime lifetime = ColumnDataCollectionLifetime::REGULAR);

	//! Appends a datachunk with the given batch index to the batched collection
	DUCKDB_API void Append(DataChunk &input, idx_t batch_index);

	//! Merge the other batched chunk collection into this batched collection
	DUCKDB_API void Merge(BatchedDataCollection &other);

	// Initialize a scan over a range of batches of the batched chunk collection
	void InitializeScan(BatchedChunkScanState &state, const BatchedChunkIteratorRange &range);

	//! Initialize a scan over the batched chunk collection
	DUCKDB_API void InitializeScan(BatchedChunkScanState &state);

	//! Scan a chunk from the batched chunk collection, in-order of batch index
	DUCKDB_API void Scan(BatchedChunkScanState &state, DataChunk &output);

	//! Fetch a column data collection from the batched data collection - this consumes all of the data stored within
	DUCKDB_API std::unique_ptr<ColumnDataCollection> FetchCollection();

	//! Inspect how many tuples this batched data collection contains
	DUCKDB_API idx_t Count() const;

	//! Create an iterator range from the provided indices
	BatchedChunkIteratorRange BatchRange(idx_t begin = 0, idx_t end = DConstants::INVALID_INDEX);

private:
	std::unique_ptr<ColumnDataCollection> CreateCollection() const;

	struct CachedCollection {
		idx_t batch_index = DConstants::INVALID_INDEX;
		ColumnDataCollection *collection = nullptr;
		ColumnDataAppendState append_state;
	};

	ClientContext &context;
	std::vector<LogicalType> types;
	ColumnDataAllocatorType allocator_type;
	ColumnDataCollectionLifetime lifetime;
	//! The data of the batched chunk collection - a set of batch_index -> ColumnDataCollection pointers
	std::map<idx_t, std::unique_ptr<ColumnDataCollection>> data;
	//! The last batch collection that was inserted into
	CachedCollection last_collection;
};

} // namespace duckdb
