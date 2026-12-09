//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/row/partitioned_tuple_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types/row/tuple_data_allocator.hpp"
#include "iresearch/common/types/row/tuple_data_collection.hpp"

namespace duckdb {

//! Local state for parallel partitioning
struct PartitionedTupleDataAppendState {
public:
	unsafe_vector<TupleDataCursor> cursors;
	unsafe_vector<TupleDataPinState> partition_pin_states;
	unsafe_vector<idx_t> advanced_partitions;
	TupleDataChunkState chunk_state;

	//! Utility Vector for when repartitioning and copying rows straight from one collection to another
	unique_ptr<Vector> utility_vector;
};

class PartitionedTupleDataRepartitionKeyTracker {
public:
	virtual ~PartitionedTupleDataRepartitionKeyTracker() = default;

	virtual void RepartitionChunk(TupleDataCollection &source_partition, TupleDataChunkState &source_chunk,
	                              PartitionedTupleDataAppendState &target_append, idx_t count) = 0;
};

//! PartitionedTupleData partitions row data based on the radix of a hash
class PartitionedTupleData {
public:
	PartitionedTupleData(BufferManager &buffer_manager, shared_ptr<TupleDataLayout> layout_ptr, MemoryTag tag,
	                     idx_t radix_bits, idx_t hash_col_idx, QueryContext context = QueryContext(),
	                     idx_t skip_bits = 0);

public:
	//! Get the layout of this PartitionedTupleData
	shared_ptr<TupleDataLayout> GetLayoutPtr() const;
	const TupleDataLayout &GetLayout() const;
	idx_t GetRadixBits() const {
		return radix_bits;
	}
	//! Initializes a local state for parallel partitioning that can be merged into this PartitionedTupleData
	void InitializeAppendState(PartitionedTupleDataAppendState &state,
	                           TupleDataPinProperties properties = TupleDataPinProperties::UNPIN_AFTER_DONE) const;
	//! Appends a DataChunk to this PartitionedTupleData
	void Append(PartitionedTupleDataAppendState &state, DataChunk &input,
	            const SelectionVector &append_sel = *FlatVector::IncrementalSelectionVector(),
	            const idx_t append_count = DConstants::INVALID_INDEX);
	//! Appends a DataChunk to this PartitionedTupleData
	//! - ToUnifiedFormat has already been called
	void AppendUnified(PartitionedTupleDataAppendState &state, DataChunk &input,
	                   const SelectionVector &append_sel = *FlatVector::IncrementalSelectionVector(),
	                   const idx_t append_count = DConstants::INVALID_INDEX);
	//! Flushes any remaining data in the append state into this PartitionedTupleData
	void FlushAppendState(PartitionedTupleDataAppendState &state);
	class RowTaker {
	public:
		RowTaker(PartitionedTupleData &data_p, PartitionedTupleDataAppendState &state_p)
		    : data(data_p), state(state_p), cursors(state_p.cursors.data()), row_width(data_p.layout.GetRowWidth()) {
			D_ASSERT(data.layout.AllConstant());
		}
		RowTaker(const RowTaker &) = delete;
		RowTaker &operator=(const RowTaker &) = delete;
		~RowTaker() {
			data.count += taken;
			data.data_size += taken * row_width;
		}
		data_ptr_t Take(const idx_t partition_index) {
			auto &cursor = cursors[partition_index];
			if (DUCKDB_UNLIKELY(!cursor.Fits(0))) {
				data.AdvanceCursor(state, partition_index, 0);
			}
			taken++;
			return cursor.rows.Take(row_width);
		}

	private:
		PartitionedTupleData &data;
		PartitionedTupleDataAppendState &state;
		TupleDataCursor *cursors;
		const idx_t row_width;
		idx_t taken = 0;
	};
	//! Combine another PartitionedTupleData into this PartitionedTupleData
	void Combine(PartitionedTupleData &other);
	//! Resets this PartitionedTupleData
	void Reset();
	//! Repartition this PartitionedTupleData into the new PartitionedTupleData
	void Repartition(ClientContext &context, PartitionedTupleData &new_partitioned_data,
	                 optional_ptr<PartitionedTupleDataRepartitionKeyTracker> key_tracker = nullptr);
	//! Unpins the data
	void Unpin();
	//! Get the partitions in this PartitionedTupleData
	unsafe_vector<unique_ptr<TupleDataCollection>> &GetPartitions();
	//! Get the data of this PartitionedTupleData as a single unpartitioned TupleDataCollection
	unique_ptr<TupleDataCollection> GetUnpartitioned();
	//! Get the count of this PartitionedTupleData
	idx_t Count() const;
	//! Get the size (in bytes) of this PartitionedTupleData
	idx_t SizeInBytes() const;
	//! Get the number of partitions of this PartitionedTupleData
	idx_t PartitionCount() const;
	//! Get the count and size of the largest partition
	void GetSizesAndCounts(vector<idx_t> &partition_sizes, vector<idx_t> &partition_counts) const;

private:
	static constexpr idx_t PREFETCH_MIN_FANOUT_BITS = 6;
	static constexpr idx_t PREFETCH_MAX_FANOUT_BITS = 8;
	static constexpr idx_t PREFETCH_DISTANCE = 8;

	//! Appends rows to this PartitionedTupleData
	void Append(PartitionedTupleDataAppendState &state, TupleDataChunkState &input, const idx_t count,
	            const idx_t fanout_bits);
	void FinishAppend(PartitionedTupleDataAppendState &state, idx_t partition_index);
	void AdvanceCursor(PartitionedTupleDataAppendState &state, idx_t partition_index, idx_t heap_size);
	idx_t TakeHashedRows(PartitionedTupleDataAppendState &state, const hash_t *hashes, const SelectionVector &hash_sel,
	                     const SelectionVector &append_sel, idx_t append_count, const idx_t heap_sizes[],
	                     idx_t fanout_bits);
	template <bool HEAP, bool DESTRUCTOR, bool PREFETCH, bool HASH_SEL, bool APPEND_SEL>
	idx_t TakeHashedRows(PartitionedTupleDataAppendState &state, data_ptr_t rows[], data_ptr_t heaps[],
	                     const hash_t *hashes, const SelectionVector &hash_sel, const SelectionVector &append_sel,
	                     idx_t append_count, const idx_t heap_sizes[]);
	void ReleasePreviousBlocks(PartitionedTupleDataAppendState &state);
	//! Create a collection for a specific a partition
	unique_ptr<TupleDataCollection> CreatePartitionCollection() {
		return make_uniq<TupleDataCollection>(buffer_manager, layout_ptr, tag, stl_allocator, context);
	}
	//! Verify count/data size of this PartitionedTupleData
	void Verify() const;

private:
	BufferManager &buffer_manager;
	//! The query context, used to attribute eviction/spill I/O of the partitions to the query
	QueryContext context;
	shared_ptr<ArenaAllocator> stl_allocator;

	shared_ptr<TupleDataLayout> layout_ptr;
	const TupleDataLayout &layout;

	const MemoryTag tag;

	//! The number of radix bits
	const idx_t radix_bits;
	//! The index of the column holding the hashes
	const idx_t hash_col_idx;
	const idx_t skip_bits;

	idx_t count;
	idx_t data_size;

	mutex lock;
	unsafe_vector<unique_ptr<TupleDataCollection>> partitions;
};

} // namespace duckdb
