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
#include <absl/base/optimization.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <exception>
#include <expected>
#include <vector>

#include "iresearch/io/buffer/block_allocator.hpp"
#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/file_buffer.hpp"
#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/io/buffer/memory_tag.hpp"
#include "iresearch/io/buffer/temporary_file_information.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class TemporaryMemoryManager;
struct EvictionQueue;

//! The BufferPool is in charge of handling memory management for every database
//! of the process. It defines the memory limit and implements priority eviction
//! among all users of the pool.
class BufferPool {
  friend class absl::NoDestructor<BufferPool>;
  friend class Allocator;
  friend class BlockMemory;
  friend class BlockHandle;
  friend class BlockManager;
  friend class BlockCopyStore;
  friend class BufferManager;
  friend class StandardBufferManager;

  BufferPool();

 public:
  static BufferPool& Get();

  void Open(RuntimeConfig& config);
  void Close();

  //! Set a new memory limit to the buffer pool, throws an exception if the new
  //! limit is too low and not enough blocks can be evicted
  void SetLimit(idx_t limit, const char* exception_postscript);

  //! If bulk deallocation larger than this occurs, flush outstanding
  //! allocations
  void SetAllocatorBulkDeallocationFlushThreshold(idx_t threshold) {
    allocator_bulk_deallocation_flush_threshold = threshold;
  }
  idx_t GetAllocatorBulkDeallocationFlushThreshold() const {
    return allocator_bulk_deallocation_flush_threshold;
  }

  void SetExternalFileCacheMinMemory(idx_t size) {
    external_file_cache_min_memory = size;
  }
  idx_t GetExternalFileCacheMinMemory() const;

  SharedBudget& Root() { return root; }
  [[nodiscard]] SharedBudget::Failure TryCharge(SharedBudget& account,
                                                MemoryTag tag,
                                                idx_t bytes) noexcept;
  void Charge(SharedBudget& account, MemoryTag tag, idx_t bytes);
  using TryChargeFunction = absl::FunctionRef<SharedBudget::Failure()>;
  [[nodiscard]] SharedBudget::Failure Reclaim(
    TryChargeFunction charge, const GlobalObjectCache::Handle& requester = {});
  void ReclaimOrThrow(SharedBudget::Failure failure, idx_t bytes,
                      TryChargeFunction charge);
  idx_t MissingFor(QueryContext context, idx_t bytes);
  void Overdraw(SharedBudget& account, MemoryTag tag, idx_t bytes) noexcept;
  void Free(SharedBudget& account, MemoryTag tag, idx_t bytes) noexcept;
  idx_t GetTagMemory(MemoryTag tag) const noexcept;
  Allocator& GetBufferAllocator(MemoryTag tag = MemoryTag::ALLOCATOR) {
    return buffer_allocators[static_cast<uint8_t>(tag)];
  }
  Allocator& GetServerAllocator() { return server_allocator; }

  class ABSL_CACHELINE_ALIGNED EvictionProgress {
   public:
    class Scope {
     public:
      explicit Scope(EvictionProgress& progress_p) : progress(progress_p) {
        progress.state.fetch_add(1, std::memory_order_relaxed);
      }
      ~Scope();
      Scope(const Scope&) = delete;
      Scope& operator=(const Scope&) = delete;

      bool reclaimed = false;

     private:
      EvictionProgress& progress;
    };

    uint64_t Generation() const {
      return state.load(std::memory_order_acquire) / kGeneration;
    }
    bool Await(uint64_t generation) const;

   private:
    static constexpr uint64_t kGeneration = uint64_t(1) << 32;
    std::atomic<uint64_t> state{0};
  };
  EvictionProgress& GetCacheProgress() { return cache_progress; }

  idx_t GetUsedMemory(bool flush = true) const {
    return flush ? root.Used() : root.Estimate();
  }

  idx_t GetMaxMemory() const { return root.Limit(); }

  idx_t GetOperatorMemoryLimit() const { return GetMaxMemory(); }

  TemporaryMemoryManager& GetTemporaryMemoryManager() {
    return *temporary_memory_manager;
  }

  std::vector<EvictionQueueInformation> GetEvictionQueueInfo() const;

 private:
  [[nodiscard]] std::expected<BufferPoolReservation, SharedBudget::Failure>
  EvictBlocks(QueryContext context, SharedBudget& budget, MemoryTag tag,
              idx_t extra_memory,
              std::unique_ptr<FileBuffer>* buffer = nullptr);
  struct EvictionGenerations {
    uint64_t blocks;
    uint64_t cache;
  };
  SharedBudget::Failure EvictUntil(
    TryChargeFunction charge,
    absl::FunctionRef<bool(SharedBudget::Failure failure,
                           EvictionGenerations seen)>
      evict);
  bool EvictAny(QueryContext context, SharedBudget::Failure failure,
                EvictionGenerations seen,
                const GlobalObjectCache::Handle& requester,
                idx_t reuse_size = 0,
                std::unique_ptr<FileBuffer>* buffer = nullptr);
  struct EvictionRequest {
    QueryContext context;
    idx_t reuse_size;
    std::unique_ptr<FileBuffer>* buffer;
    std::exception_ptr spill_error;
    const SharedBudget* owner = nullptr;
    bool busy = false;
  };
  bool TryEvict(EvictionRequest& request, SharedBudget::Failure failure,
                EvictionGenerations seen,
                const GlobalObjectCache::Handle& requester);
  idx_t EvictQueues(EvictionRequest& request, idx_t bytes);
  idx_t EvictQueue(EvictionRequest& request, EvictionQueue& queue, idx_t bytes,
                   idx_t keep);
  void ChangeLimit(idx_t limit, const char* exception_postscript)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(limit_lock);

  //! Return freed memory to the OS, optionally releasing up to extra_memory
  //! from the block allocator's pool
  void FlushAllocator(const optional_idx extra_memory = optional_idx()) {
    block_allocator.FlushAll(extra_memory);
  }
  //! Flush the allocator if the memory freed since the last flush could push
  //! resident memory past the limit
  void FlushOnBulkDeallocation();
  void FlushAfterAllocation(idx_t bytes);
  //! Freed memory that has to accumulate before the allocator is flushed
  idx_t GetBulkDeallocationFlushThreshold() const;

  //! A loaded block joins the eviction queue of its type and priority, and
  //! leaves it once it is unloaded or destroyed. Requires the block lock, or
  //! exclusive ownership of the block.
  void AddBlock(BlockMemory& memory);
  void RemoveBlock(BlockMemory& memory);
  //! The blocks of [tag] evicted since start
  idx_t GetEvictions(MemoryTag tag) const {
    return evictions_per_tag[uint8_t(tag)].load(std::memory_order_relaxed);
  }
  void CountEviction(const BlockMemory& memory);
  void SubtractEvictedData(MemoryTag tag, idx_t size) {
    const auto evicted = evicted_data_per_tag[uint8_t(tag)].fetch_sub(
      size, std::memory_order_relaxed);
    if (evicted < size) [[unlikely]] {
      ThrowEvictedDataUnderflow(size, evicted);
    }
  }
  [[noreturn, gnu::noinline]] static void ThrowEvictedDataUnderflow(
    idx_t size, idx_t evicted);
  //! Gets the eviction queue for the specified type
  EvictionQueue& GetEvictionQueueForBlockMemory(const BlockMemory& memory);

  //! The lock for changing the memory limit
  absl::Mutex limit_lock;
  struct alignas(128) TagUsage {
    std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> bytes{};
  };
  std::array<TagUsage, SharedCounter::kSlots> tag_usage;
  SharedBudget root;
  SharedBudget server;
  std::array<Allocator, MEMORY_TAG_COUNT> buffer_allocators;
  Allocator server_allocator;
  //! If bulk deallocation larger than this occurs, flush outstanding
  //! allocations
  std::atomic<idx_t> allocator_bulk_deallocation_flush_threshold;
  //! Freed memory is flushed once it exceeds this fraction of the memory limit
  static constexpr idx_t BULK_DEALLOCATION_FLUSH_DIVISOR = 16;
  std::atomic<idx_t> external_file_cache_min_memory;
  static constexpr idx_t EXTERNAL_FILE_CACHE_MIN_MEMORY_DIVISOR = 20;
  //! Eviction queues
  std::vector<std::unique_ptr<EvictionQueue>> queues;
  //! Memory manager for concurrently used temporary memory, e.g., for physical
  //! operators
  std::unique_ptr<TemporaryMemoryManager> temporary_memory_manager;
  //! The block allocator
  BlockAllocator& block_allocator;
  std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> evictions_per_tag{};
  std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> evicted_data_per_tag{};
  std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> temporary_writes_per_tag{};
  std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> temporary_reads_per_tag{};
  EvictionProgress block_progress;
  EvictionProgress cache_progress;
};

}  // namespace duckdb
