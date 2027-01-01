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

#include <span>

#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/execution/collection/tuple_data_allocator.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"

namespace duckdb {

//! Local state for parallel partitioning
struct PartitionedTupleDataAppendState {
 public:
  std::vector<TupleDataCursor> cursors;
  std::vector<TupleDataPinState> partition_pin_states;
  std::vector<idx_t> advanced_partitions;
  TupleDataChunkState chunk_state;

  //! Utility Vector for when repartitioning and copying rows straight from one
  //! collection to another
  std::unique_ptr<Vector> utility_vector;
};

class PartitionedTupleDataRepartitionKeyTracker {
 public:
  virtual ~PartitionedTupleDataRepartitionKeyTracker() = default;

  virtual void RepartitionChunk(TupleDataCollection& source_partition,
                                TupleDataChunkState& source_chunk,
                                PartitionedTupleDataAppendState& target_append,
                                idx_t count) = 0;
};

//! PartitionedTupleData partitions row data based on the radix of a hash
class PartitionedTupleData {
 public:
  PartitionedTupleData(BufferManager& buffer_manager,
                       std::shared_ptr<TupleDataLayout> layout_ptr,
                       MemoryTag tag, idx_t radix_bits, idx_t hash_col_idx,
                       QueryContext context = QueryContext(),
                       idx_t skip_bits = 0);

 public:
  //! Get the layout of this PartitionedTupleData
  std::shared_ptr<TupleDataLayout> GetLayoutPtr() const { return layout_ptr; }
  const TupleDataLayout& GetLayout() const { return *layout_ptr; }
  idx_t GetRadixBits() const { return radix_bits; }
  //! Initializes a local state for parallel partitioning that can be merged
  //! into this PartitionedTupleData
  void InitializeAppendState(PartitionedTupleDataAppendState& state,
                             TupleDataPinProperties properties =
                               TupleDataPinProperties::UNPIN_AFTER_DONE) const;
  //! Appends a DataChunk to this PartitionedTupleData
  void Append(PartitionedTupleDataAppendState& state, DataChunk& input,
              const SelectionVector& append_sel =
                *FlatVector::IncrementalSelectionVector(),
              const idx_t append_count = DConstants::INVALID_INDEX);
  //! Appends a DataChunk to this PartitionedTupleData
  //! - ToUnifiedFormat has already been called
  void AppendUnified(PartitionedTupleDataAppendState& state, DataChunk& input,
                     const SelectionVector& append_sel =
                       *FlatVector::IncrementalSelectionVector(),
                     const idx_t append_count = DConstants::INVALID_INDEX);
  void AppendRows(PartitionedTupleDataAppendState& state,
                  TupleDataChunkState& input, const idx_t count) {
    Append(state, input, count, radix_bits);
  }
  //! Flushes any remaining data in the append state into this
  //! PartitionedTupleData
  void FlushAppendState(PartitionedTupleDataAppendState& state);
  //! Combine another PartitionedTupleData into this PartitionedTupleData
  void Combine(PartitionedTupleData& other);
  //! Resets this PartitionedTupleData
  void Reset();
  //! Repartition this PartitionedTupleData into the new PartitionedTupleData
  void Repartition(ClientContext& context,
                   PartitionedTupleData& new_partitioned_data,
                   optional_ptr<PartitionedTupleDataRepartitionKeyTracker>
                     key_tracker = nullptr,
                   TupleDataPinProperties properties =
                     TupleDataPinProperties::UNPIN_AFTER_DONE,
                   bool own_strings = false);
  //! Unpins the data
  void Unpin();
  //! Get the partitions in this PartitionedTupleData
  auto& GetPartitions(this auto& self) { return self.partitions; }
  //! Get the data of this PartitionedTupleData as a single unpartitioned
  //! TupleDataCollection
  std::unique_ptr<TupleDataCollection> GetUnpartitioned();
  //! Get the count of this PartitionedTupleData
  idx_t Count() const { return count; }
  //! Get the size (in bytes) of this PartitionedTupleData
  idx_t SizeInBytes() const {
    return data_size + stl_allocator->AllocationSize();
  }
  //! Bytes allocated for the partitions' blocks, including their unused
  //! capacity
  idx_t GetAllocatedSizeInBytes() const;
  //! Get the number of partitions of this PartitionedTupleData
  idx_t PartitionCount() const { return partitions.size(); }
  //! Get the count and size of the largest partition
  void GetSizesAndCounts(std::span<idx_t> partition_sizes,
                         std::span<idx_t> partition_counts) const;
  idx_t GetRowCount(const PartitionedTupleDataAppendState& state,
                    const idx_t partition) const {
    return partitions[partition]->Count() +
           state.cursors[partition].rows.Uncommitted() / layout.GetRowWidth();
  }
  std::vector<idx_t> GetRowCounts(
    const PartitionedTupleDataAppendState& state) const;

 private:
  static constexpr idx_t PREFETCH_MIN_FANOUT_BITS = 6;
  static constexpr idx_t PREFETCH_MAX_FANOUT_BITS = 8;
  static constexpr idx_t PREFETCH_DISTANCE = 8;

  //! Appends rows to this PartitionedTupleData
  void Append(PartitionedTupleDataAppendState& state,
              TupleDataChunkState& input, const idx_t count,
              const idx_t fanout_bits, bool own_strings = false);
  void FinishAppend(PartitionedTupleDataAppendState& state,
                    idx_t partition_index);
  void AdvanceCursor(PartitionedTupleDataAppendState& state,
                     idx_t partition_index, idx_t heap_size);
  idx_t TakeHashedRows(PartitionedTupleDataAppendState& state,
                       const hash_t* hashes, const SelectionVector& hash_sel,
                       const SelectionVector& append_sel, idx_t append_count,
                       const idx_t heap_sizes[], idx_t fanout_bits,
                       bool has_heap);
  template<bool HEAP, bool DESTRUCTOR, bool PREFETCH, bool HASH_SEL,
           bool APPEND_SEL>
  idx_t TakeHashedRows(PartitionedTupleDataAppendState& state,
                       data_ptr_t rows[], data_ptr_t heaps[],
                       const hash_t* hashes, const SelectionVector& hash_sel,
                       const SelectionVector& append_sel, idx_t append_count,
                       const idx_t heap_sizes[]);
  void ReleasePreviousBlocks(PartitionedTupleDataAppendState& state);
  //! Create a collection for a specific a partition
  std::unique_ptr<TupleDataCollection> CreatePartitionCollection() {
    return std::make_unique<TupleDataCollection>(buffer_manager, layout_ptr,
                                                 tag, stl_allocator, context);
  }
  //! Verify count/data size of this PartitionedTupleData
  void Verify() const;

 private:
  BufferManager& buffer_manager;
  //! The query context, used to attribute eviction/spill I/O of the partitions
  //! to the query
  QueryContext context;
  std::shared_ptr<ArenaAllocator> stl_allocator;

  std::shared_ptr<TupleDataLayout> layout_ptr;
  const TupleDataLayout& layout;

  const MemoryTag tag;

  //! The number of radix bits
  const idx_t radix_bits;
  //! The index of the column holding the hashes
  const idx_t hash_col_idx;
  const idx_t skip_bits;

  idx_t count{0};
  idx_t data_size{0};

  absl::Mutex lock;
  std::vector<std::unique_ptr<TupleDataCollection>> partitions;
};

}  // namespace duckdb
