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
#include "iresearch/utils/containers/arena_vector.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"
#include "server/execution/collection/tuple_data_states.hpp"

namespace duckdb {

struct TupleDataSegment;
struct TupleDataChunk;
struct TupleDataChunkPart;
class ContinuousIdSet;

struct TupleDataBlock {
 public:
  TupleDataBlock(std::shared_ptr<BlockHandle> handle, idx_t capacity_p);

  //! Disable copy constructors
  TupleDataBlock(const TupleDataBlock& other) = delete;
  TupleDataBlock& operator=(const TupleDataBlock&) = delete;

  //! Enable move constructors
  TupleDataBlock(TupleDataBlock&& other) noexcept;

 public:
  //! Remaining capacity (in bytes)
  idx_t RemainingCapacity() const {
    D_ASSERT(size <= capacity);
    return capacity - size;
  }

  //! Remaining capacity (in rows)
  idx_t RemainingCapacity(idx_t row_width) const {
    return RemainingCapacity() / row_width;
  }

 public:
  //! The underlying row block
  std::shared_ptr<BlockHandle> handle;
  //! Capacity (in bytes)
  idx_t capacity;
  //! Occupied size (in bytes)
  idx_t size;
};

class TupleDataAllocator {
 public:
  TupleDataAllocator(BufferManager& buffer_manager,
                     std::shared_ptr<TupleDataLayout> layout_ptr, MemoryTag tag,
                     std::shared_ptr<ArenaAllocator> stl_allocator,
                     QueryContext context = QueryContext());
  TupleDataAllocator(TupleDataAllocator& allocator);

  ~TupleDataAllocator();

  //! Get the buffer manager
  BufferManager& GetBufferManager();
  //! Get the buffer allocator
  Allocator& GetAllocator();
  //! Get the STL allocator
  ArenaAllocator& GetStlAllocator();
  const TupleDataLayout& GetLayout() const;
  //! Number of row blocks
  idx_t RowBlockCount() const;
  //! Number of heap blocks
  idx_t HeapBlockCount() const;
  //! Bytes of the row and heap blocks, including their unused capacity
  idx_t GetBlockAllocationSize() const;
  //! Sets the partition index of this tuple data allocator
  void SetPartitionIndex(idx_t index);
  //! Gets the partition index of this tuple data allocator
  idx_t GetPartitionIndex() const;

 public:
  idx_t CommitCursor(TupleDataSegment& segment, TupleDataCursor& cursor);
  void AdvanceCursor(TupleDataSegment& segment, TupleDataPinState& pin_state,
                     TupleDataCursor& cursor, idx_t heap_size);
  void ReleasePreviousBlocks(TupleDataPinState& pin_state,
                             TupleDataSegment& segment);
  //! Initializes a chunk, making its pointers valid
  void InitializeChunkState(TupleDataSegment& segment,
                            TupleDataPinState& pin_state,
                            TupleDataChunkState& chunk_state, idx_t chunk_idx,
                            bool init_heap);
  static void RecomputeHeapPointers(Vector& old_heap_ptrs,
                                    const SelectionVector& old_heap_sel,
                                    const data_ptr_t row_locations[],
                                    Vector& new_heap_ptrs, const idx_t offset,
                                    const idx_t count,
                                    const TupleDataLayout& layout,
                                    const idx_t base_col_offset);
  static void VerifyStrings(const TupleDataLayout& layout,
                            const data_ptr_t row_locations[],
                            const idx_t offset, const idx_t count,
                            const idx_t base_col_offset);
  static void FindHeapPointers(TupleDataChunkState& chunk_state,
                               SelectionVector& not_found,
                               idx_t& not_found_count,
                               const TupleDataLayout& layout,
                               const idx_t base_col_offset);
  //! Releases or stores any handles in the management state that are no longer
  //! required
  void ReleaseOrStoreHandles(TupleDataPinState& state,
                             TupleDataSegment& segment, TupleDataChunk& chunk,
                             bool release_heap);
  //! Releases or stores ALL handles in the management state
  void ReleaseOrStoreHandles(TupleDataPinState& state,
                             TupleDataSegment& segment);
  //! Sets 'can_destroy' to true for all blocks so they aren't added to the
  //! eviction queue
  void SetDestroyBufferUponUnpin();
  //! Release all row/heap blocks and reset the allocator for reuse without a
  //! heap allocation
  void Reset();
  //! Destroy the blocks between the given indices
  void DestroyRowBlocks(idx_t row_block_begin, idx_t row_block_end);
  void DestroyHeapBlocks(idx_t heap_block_begin, idx_t heap_block_end);

 private:
  //! Internal function for InitializeChunkState
  void InitializeChunkStateInternal(
    TupleDataPinState& pin_state, TupleDataChunkState& chunk_state,
    bool init_heap,
    std::span<std::reference_wrapper<TupleDataChunkPart>> parts);
  //! Internal function for ReleaseOrStoreHandles
  static void ReleaseOrStoreHandlesInternal(
    TupleDataSegment& segment, arena_vector<BufferHandle>& pinned_row_handles,
    buffer_handle_map_t& handles, const ContinuousIdSet& block_ids,
    arena_vector<TupleDataBlock>& blocks, TupleDataPinProperties properties);
  //! Create a row/heap block, store the handle in pin_state so the block stays
  //! pinned
  void CreateRowBlock(TupleDataSegment& segment, TupleDataPinState& pin_state);
  void CreateHeapBlock(TupleDataSegment& segment, TupleDataPinState& pin_state,
                       idx_t size);
  //! Pins the given row block
  BufferHandle& PinRowBlock(TupleDataPinState& state, uint32_t row_block_index);
  //! Pins the given heap block
  BufferHandle& PinHeapBlock(TupleDataPinState& state,
                             uint32_t heap_block_index);
  //! Gets the pointer to the rows for the given chunk part
  data_ptr_t GetRowPointer(TupleDataPinState& state,
                           const TupleDataChunkPart& part);
  //! Gets the base pointer to the heap for the given chunk part
  data_ptr_t GetBaseHeapPointer(TupleDataPinState& state,
                                const TupleDataChunkPart& part);

 private:
  //! Shared allocator for STL allocations
  std::shared_ptr<ArenaAllocator> stl_allocator;
  //! The buffer manager
  BufferManager& buffer_manager;
  //! The query context, used to attribute eviction/spill I/O to the query
  QueryContext context;
  //! The layout of the data
  std::shared_ptr<TupleDataLayout> layout_ptr;
  const TupleDataLayout& layout;
  //! Memory tag (for keeping track what the allocated memory belongs to)
  const MemoryTag tag;
  //! Partition index (optional, if partitioned)
  optional_idx partition_index;
  //! Blocks storing the fixed-size rows
  arena_vector<TupleDataBlock> row_blocks;
  //! Blocks storing the variable-size data of the fixed-size rows (e.g.,
  //! string, list)
  arena_vector<TupleDataBlock> heap_blocks;
};

}  // namespace duckdb
