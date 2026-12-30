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

#include <absl/base/no_destructor.h>
#include <absl/synchronization/mutex.h>

#include <cstdlib>
#include <memory>

#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

struct BlockQueue;

class BlockAllocator {
  friend class absl::NoDestructor<BlockAllocator>;
  friend class BlockAllocatorThreadLocalState;
  friend class BufferPool;

  BlockAllocator(idx_t block_size, idx_t virtual_memory_size);
  void ValidateSize(idx_t bytes) const;
  void Resize(idx_t bytes, bool grow_only);

 public:
  static BlockAllocator& Get();

  static data_ptr_t AllocateUnpooled(idx_t size);
  static void FreeUnpooled(data_ptr_t pointer) { std::free(pointer); }
  static data_ptr_t ReallocateUnpooled(data_ptr_t pointer, idx_t new_size);

  //! Resize physical memory (can only be increased)
  void Resize(idx_t new_physical_memory_size);
  idx_t GetPhysicalMemorySize() const {
    return physical_memory_size.load(std::memory_order_relaxed);
  }

  //! Allocation functions (same API as Allocator)
  data_ptr_t AllocateData(idx_t size) const;
  void FreeData(data_ptr_t pointer, idx_t size) const;
  data_ptr_t ReallocateData(data_ptr_t pointer, idx_t old_size,
                            idx_t new_size) const;

  //! Flush outstanding allocations
  bool SupportsFlush() const;
  void ThreadFlush(bool allocator_background_threads, idx_t threshold,
                   idx_t thread_count) const;
  void FlushAll(optional_idx extra_memory = optional_idx()) const;
  //! Memory freed since the last flush, which the allocator may still hold
  idx_t GetDeallocatedSinceFlush() const {
    return deallocated_since_flush.Get(false);
  }
  idx_t ClaimDeallocated(idx_t threshold) const;
  void AddDeallocated(const idx_t size) const {
    deallocated_since_flush.Add(size, SharedCounter::SlotIndex());
  }

 private:
  bool IsActive() const {
    return virtual_memory_space.load(std::memory_order_relaxed);
  }
  bool IsEnabled() const {
    return physical_memory_size.load(std::memory_order_relaxed) != 0;
  }
  bool IsInPool(data_ptr_t pointer) const;

  idx_t ModuloBlockSize(const idx_t n) const { return n & (block_size - 1); }
  idx_t DivBlockSize(const idx_t n) const { return n >> block_size_div_shift; }

  uint32_t GetBlockID(data_ptr_t pointer) const;
  data_ptr_t GetPointer(uint32_t block_id) const;

  void VerifyBlockID(uint32_t block_id) const;

  void FreeInternal(idx_t extra_memory) const;
  void FreeContiguousBlocks(uint32_t block_id_start,
                            uint32_t block_id_end_including) const;

 private:
  //! Memory freed since the last flush
  mutable SharedCounter deallocated_since_flush;

  //! Block size (power of two)
  const idx_t block_size;
  //! Shift for dividing by block size
  const idx_t block_size_div_shift;

  //! Size of the virtual memory
  const idx_t virtual_memory_size;
  //! Pointer to the start of the virtual memory
  std::atomic<data_ptr_t> virtual_memory_space;

  //! Mutex for modifying physical memory size
  absl::Mutex physical_memory_lock;
  //! Size of the physical memory
  std::atomic<idx_t> physical_memory_size;

  //! Untouched block IDs
  std::unique_ptr<BlockQueue> untouched;
  //! Touched by block IDs
  std::unique_ptr<BlockQueue> touched;
};

}  // namespace duckdb
