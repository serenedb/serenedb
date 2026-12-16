//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/buffer_pool.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/memory_tag.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_buffer.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/storage/buffer/block_handle.hpp"
#include "iresearch/storage/buffer/temporary_file_information.hpp"
#include "iresearch/utils/tracked.hpp"

#include <array>

namespace duckdb {

class TemporaryMemoryManager;
class ObjectCache;
struct EvictionQueue;

//! The BufferPool is in charge of handling memory management for one or more databases. It defines memory limits
//! and implements priority eviction among all users of the pool.
class BufferPool : public irs::MemoryReclaimer {
	friend class BlockMemory;
	friend class BlockHandle;
	friend class BlockManager;
	friend class BufferManager;
	friend class StandardBufferManager;

public:
	BufferPool(irs::SharedBudget &memory, BlockAllocator &block_allocator, idx_t maximum_memory,
	           idx_t allocator_bulk_deallocation_flush_threshold, idx_t external_file_cache_min_memory);
	virtual ~BufferPool();

	//! Set a new memory limit to the buffer pool, throws an exception if the new limit is too low and not enough
	//! blocks can be evicted
	void SetLimit(idx_t limit, const char *exception_postscript);

	//! If bulk deallocation larger than this occurs, flush outstanding allocations
	void SetAllocatorBulkDeallocationFlushThreshold(idx_t threshold);

	void SetExternalFileCacheMinMemory(idx_t size);
	idx_t GetExternalFileCacheMinMemory() const;

	irs::SharedBudget &GetAccount(MemoryTag tag) {
		return tag_accounts[static_cast<uint8_t>(tag)];
	}
	const irs::SharedBudget &GetAccount(MemoryTag tag) const {
		return tag_accounts[static_cast<uint8_t>(tag)];
	}
	irs::SharedBudget &GetMemory() const {
		return *tag_accounts.front().Parent();
	}

	idx_t GetUsedMemory(bool flush = true) const;

	idx_t GetMaxMemory() const;

	bool ReclaimMemory(size_t bytes) final;

	virtual idx_t GetOperatorMemoryLimit() const;

	TemporaryMemoryManager &GetTemporaryMemoryManager();

	std::vector<EvictionQueueInformation> GetEvictionQueueInfo() const;

	//! Take per-database ObjectCache under buffer pool's memory management.
	//! Notice, object cache should be registered for at most once, otherwise InvalidInput exception is thrown.
	void SetObjectCache(ObjectCache *object_cache_p) {
		if (object_cache != nullptr) {
			throw InvalidInputException("Object cache has already been registered in buffer pool, cannot re-register!");
		}
		object_cache = object_cache_p;
	}

protected:
	//! Evict blocks until the currently used memory + extra_memory fit, returns false if this was not possible
	//! (i.e. not enough blocks could be evicted)
	//! If the "buffer" argument is specified AND the system can find a buffer to re-use for the given allocation size
	//! "buffer" will be made to point to the re-usable memory. Note that this is not guaranteed.
	//! Returns a pair. result.first indicates if eviction was successful. result.second contains the
	//! reservation handle, which can be moved to the BlockHandle that will own the reservation.
	struct EvictionResult {
		bool success;
		TempBufferPoolReservation reservation;
	};
	EvictionResult EvictBlocks(QueryContext context, MemoryTag tag, idx_t extra_memory,
	                           std::unique_ptr<FileBuffer> *buffer = nullptr);
	idx_t EvictQueues(QueryContext context, idx_t bytes, idx_t reuse_size = 0,
	                  std::unique_ptr<FileBuffer> *buffer = nullptr);
	idx_t EvictQueue(QueryContext context, EvictionQueue &queue, idx_t bytes, idx_t keep, idx_t reuse_size,
	                 std::unique_ptr<FileBuffer> *buffer);
	bool EvictOrAwait(QueryContext context, idx_t bytes, idx_t reuse_size = 0,
	                  std::unique_ptr<FileBuffer> *buffer = nullptr);
	bool EvictAny(QueryContext context, idx_t bytes, idx_t reuse_size = 0,
	              std::unique_ptr<FileBuffer> *buffer = nullptr);
	bool ShrinkTo(idx_t limit);

	//! Return freed memory to the OS, optionally releasing up to extra_memory from the block allocator's pool
	void FlushAllocator(optional_idx extra_memory = optional_idx());
	//! Flush the allocator if the memory freed since the last flush could push resident memory past the limit
	void FlushOnBulkDeallocation();
	//! Freed memory that has to accumulate before the allocator is flushed
	idx_t GetBulkDeallocationFlushThreshold() const;

	//! A loaded block joins the eviction queue of its type and priority, and leaves it once it is unloaded or
	//! destroyed. Requires the block lock, or exclusive ownership of the block.
	void AddBlock(BlockMemory &memory);
	void RemoveBlock(BlockMemory &memory);
	//! The blocks of [tag] evicted since start
	idx_t GetEvictions(MemoryTag tag) const;
	void CountEviction(const BlockMemory &memory);
	//! Gets the eviction queue for the specified type
	EvictionQueue &GetEvictionQueueForBlockMemory(const BlockMemory &memory);

	//! How many eviction queue types we have (BLOCK and EXTERNAL_FILE go into same queue, except EXTERNAL_FILE blocks
	//! that keep a copy, the blocks of remote files)
	static constexpr idx_t EVICTION_QUEUE_TYPES = 4;
	//! How many eviction queues we have for the different FileBufferTypes
	static constexpr idx_t BLOCK_AND_EXTERNAL_FILE_QUEUE_SIZE = 1;
	static constexpr idx_t REMOTE_FILE_QUEUE_SIZE = 1;
	static constexpr idx_t MANAGED_BUFFER_QUEUE_SIZE = 6;
	static constexpr idx_t TINY_BUFFER_QUEUE_SIZE = 1;
	//! Mapping and priority order for the eviction queues
	const std::array<idx_t, EVICTION_QUEUE_TYPES> eviction_queue_sizes;

protected:
	//! The lock for changing the memory limit
	absl::Mutex limit_lock;
	//! The memory the pool holds per tag, charged to the account the memory limit is set on
	std::array<irs::SharedBudget, MEMORY_TAG_COUNT> tag_accounts;
	//! If bulk deallocation larger than this occurs, flush outstanding allocations
	std::atomic<idx_t> allocator_bulk_deallocation_flush_threshold;
	//! Freed memory is flushed once it exceeds this fraction of the memory limit
	static constexpr idx_t BULK_DEALLOCATION_FLUSH_DIVISOR = 16;
	std::atomic<idx_t> external_file_cache_min_memory;
	static constexpr idx_t EXTERNAL_FILE_CACHE_MIN_MEMORY_DIVISOR = 20;
	static constexpr idx_t OPERATOR_MEMORY_MIN_DIVISOR = 8;
	//! Eviction queues
	std::vector<std::unique_ptr<EvictionQueue>> queues;
	//! Memory manager for concurrently used temporary memory, e.g., for physical operators
	std::unique_ptr<TemporaryMemoryManager> temporary_memory_manager;
	//! The block allocator
	BlockAllocator &block_allocator;
	//! Per-database singleton object cache managed by buffer pool.
	optional_ptr<ObjectCache> object_cache = nullptr;
	std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> evictions_per_tag {};
	static constexpr uint64_t RUNNING_EVICTION = 1;
	static constexpr uint64_t FINISHED_EVICTION = uint64_t(1) << 32;
	ABSL_CACHELINE_ALIGNED std::atomic<uint64_t> eviction_progress {0};
};

} // namespace duckdb
