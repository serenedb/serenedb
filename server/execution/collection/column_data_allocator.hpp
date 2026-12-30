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

#include "iresearch/utils/memory/tracked.hpp"
#include "server/execution/collection/column_data_collection.hpp"

namespace duckdb {

struct ChunkMetaData;
struct VectorMetaData;
struct SwizzleMetaData;

struct BlockMetaData {
 public:
  //! How much space is currently used within the block
  uint32_t size;
  //! How much space is available in the block
  uint32_t capacity;

  //! The underlying block handle
  std::shared_ptr<BlockHandle> handle;

  uint32_t Capacity();
};

class ColumnDataAllocator {
 public:
  explicit ColumnDataAllocator(Allocator& allocator);
  explicit ColumnDataAllocator(BufferManager& buffer_manager);
  ColumnDataAllocator(ClientContext& context,
                      ColumnDataAllocatorType allocator_type);
  ColumnDataAllocator(ColumnDataAllocator& allocator);
  ~ColumnDataAllocator();

  //! Returns an allocator object to allocate with. This returns the allocator
  //! in IN_MEMORY_ALLOCATOR, and a buffer allocator in case of
  //! BUFFER_MANAGER_ALLOCATOR.
  Allocator& GetAllocator();
  //! Returns the buffer manager, if this is not an in-memory allocation.
  BufferManager& GetBufferManager();
  //! Returns the allocator type
  ColumnDataAllocatorType GetType() { return type; }
  void MakeShared() { shared = true; }
  bool IsShared() const { return shared; }
  idx_t BlockCount() const { return blocks.size(); }
  idx_t SizeInBytes() const {
    idx_t total_size = 0;
    for (const auto& block : blocks) {
      total_size += block.size;
    }
    return total_size;
  }
  idx_t AllocationSize() const { return allocated_size; }
  //! Sets the partition index of this tuple data collection
  void SetPartitionIndex(idx_t index) {
    D_ASSERT(!partition_index.IsValid());
    D_ASSERT(blocks.empty() && allocated_data.empty());
    partition_index = index;
  }

 public:
  void AllocateData(idx_t size, uint32_t& block_id, uint32_t& offset,
                    ChunkManagementState* chunk_state);
  void Reset();
  void ResetPreserveLastBlock();

  void InitializeChunkState(ChunkManagementState& state,
                            ChunkMetaData& meta_data);
  void InitializeChunkState(
    ChunkManagementState& state,
    const irs::TrackedVector<uint32_t>& sorted_block_ids);
  data_ptr_t GetDataPointer(ChunkManagementState& state, uint32_t block_id,
                            uint32_t offset);
  void UnswizzlePointers(ChunkManagementState& state, Vector& result,
                         SwizzleMetaData& swizzle_segment,
                         const VectorMetaData& string_heap_segment,
                         const idx_t& v_offset, const bool& copied);

  //! Prevents the block with the given id from being added to the eviction
  //! queue
  void SetDestroyBufferUponUnpin(uint32_t block_id);

 private:
  void AllocateEmptyBlock(idx_t size);
  BufferHandle AllocateBlock(idx_t size);
  BufferHandle Pin(uint32_t block_id);
  template<typename BLOCK_IDS, typename CONTAINS>
  void PinOnly(ChunkManagementState& state, const BLOCK_IDS& block_ids,
               CONTAINS&& contains);

  bool HasBlocks() const { return !blocks.empty(); }

 private:
  void AllocateBuffer(idx_t size, uint32_t& block_id, uint32_t& offset,
                      ChunkManagementState* chunk_state);
  void AllocateMemory(idx_t size, uint32_t& block_id, uint32_t& offset,
                      ChunkManagementState* chunk_state);
  void AssignPointer(uint32_t& block_id, uint32_t& offset, data_ptr_t pointer);

 private:
  ColumnDataAllocatorType type;
  //! Whether this ColumnDataAllocator is shared across ColumnDataCollections
  //! that allocate in parallel
  bool shared = false;
  union {
    //! The allocator object (if this is a IN_MEMORY_ALLOCATOR)
    Allocator* allocator;
    //! The buffer manager (if this is a BUFFER_MANAGER_ALLOCATOR)
    BufferManager* buffer_manager;
  } alloc;
  //! The set of blocks used by the column data collection
  irs::TrackedVector<BlockMetaData> blocks;
  //! The set of allocated data
  irs::TrackedVector<AllocatedData> allocated_data;
  //! Lock used in case this ColumnDataAllocator is shared across threads
  absl::Mutex lock;
  //! Total allocated size
  idx_t allocated_size = 0;
  //! Partition index (optional, if partitioned)
  optional_idx partition_index;
};

}  // namespace duckdb
