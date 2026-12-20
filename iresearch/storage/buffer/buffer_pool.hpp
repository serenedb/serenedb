//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/buffer_pool.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/enums/memory_tag.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_buffer.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/query_context.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/storage/block_allocator.hpp"
#include "iresearch/storage/buffer/block_handle.hpp"
#include "iresearch/storage/buffer/memory_budget.hpp"
#include "iresearch/storage/buffer/temporary_file_information.hpp"

#include <absl/base/no_destructor.h>
#include <absl/base/optimization.h>

#include <array>
#include <exception>
#include <vector>

namespace duckdb {

class TemporaryMemoryManager;
struct EvictionQueue;

//! The BufferPool is in charge of handling memory management for every database of the process. It defines the memory
//! limit and implements priority eviction among all users of the pool.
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
	static BufferPool &Get();

	void OpenDatabase(DBConfig &config);
	void CloseDatabase();

	//! Set a new memory limit to the buffer pool, throws an exception if the new limit is too low and not enough
	//! blocks can be evicted
	void SetLimit(idx_t limit, const char *exception_postscript);

	//! If bulk deallocation larger than this occurs, flush outstanding allocations
	void SetAllocatorBulkDeallocationFlushThreshold(idx_t threshold);
	idx_t GetAllocatorBulkDeallocationFlushThreshold() const;

	void SetExternalFileCacheMinMemory(idx_t size);
	idx_t GetExternalFileCacheMinMemory() const;

	SharedBudget &Root() {
		return root;
	}
	SharedBudget &Account(MemoryTag tag) {
		return tag_accounts[static_cast<uint8_t>(tag)];
	}
	Allocator &GetBufferAllocator() {
		return buffer_allocator;
	}
	bool ReclaimMemory(idx_t bytes, const DatabaseInstance *requester = nullptr, ClientContext *client = nullptr);

	idx_t GetUsedMemory(bool flush = true) const;

	idx_t GetMaxMemory() const;

	idx_t GetOperatorMemoryLimit() const;

	TemporaryMemoryManager &GetTemporaryMemoryManager();

	std::vector<EvictionQueueInformation> GetEvictionQueueInfo() const;

private:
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
	EvictionResult EvictBlocks(const DatabaseInstance &requester, QueryContext context, MemoryTag tag, idx_t extra_memory,
	                           std::unique_ptr<FileBuffer> *buffer = nullptr);
	bool EvictAny(QueryContext context, idx_t bytes, const DatabaseInstance *requester = nullptr,
	              idx_t reuse_size = 0, std::unique_ptr<FileBuffer> *buffer = nullptr);
	struct EvictionRequest {
		QueryContext context;
		idx_t reuse_size;
		std::unique_ptr<FileBuffer> *buffer;
		std::exception_ptr spill_error;
	};
	idx_t EvictQueues(EvictionRequest &request, idx_t bytes);
	idx_t EvictQueue(EvictionRequest &request, EvictionQueue &queue, idx_t bytes, idx_t keep);
	bool ShrinkTo(idx_t limit);
	void ChangeLimit(idx_t limit, const char *exception_postscript) ABSL_EXCLUSIVE_LOCKS_REQUIRED(limit_lock);

	//! Return freed memory to the OS, optionally releasing up to extra_memory from the block allocator's pool
	void FlushAllocator(optional_idx extra_memory = optional_idx());
	//! Flush the allocator if the memory freed since the last flush could push resident memory past the limit
	void FlushOnBulkDeallocation();
	void FlushAfterAllocation(idx_t bytes);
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

	//! The lock for changing the memory limit
	absl::Mutex limit_lock;
	idx_t open_databases ABSL_GUARDED_BY(limit_lock) = 0;
	SharedBudget root;
	std::array<SharedBudget, MEMORY_TAG_COUNT> tag_accounts;
	Allocator buffer_allocator;
	//! If bulk deallocation larger than this occurs, flush outstanding allocations
	std::atomic<idx_t> allocator_bulk_deallocation_flush_threshold;
	//! Freed memory is flushed once it exceeds this fraction of the memory limit
	static constexpr idx_t BULK_DEALLOCATION_FLUSH_DIVISOR = 16;
	std::atomic<idx_t> external_file_cache_min_memory;
	static constexpr idx_t EXTERNAL_FILE_CACHE_MIN_MEMORY_DIVISOR = 20;
	//! Eviction queues
	std::vector<std::unique_ptr<EvictionQueue>> queues;
	//! Memory manager for concurrently used temporary memory, e.g., for physical operators
	std::unique_ptr<TemporaryMemoryManager> temporary_memory_manager;
	//! The block allocator
	BlockAllocator &block_allocator;
	std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> evictions_per_tag {};
	std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> evicted_data_per_tag {};
	std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> temporary_writes_per_tag {};
	std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> temporary_reads_per_tag {};
	class ABSL_CACHELINE_ALIGNED EvictionProgress {
	public:
		uint64_t Generation() const;
		void Begin();
		void Finish(bool reclaimed);
		bool Await(uint64_t generation) const;

	private:
		static constexpr uint64_t kGeneration = uint64_t(1) << 32;
		std::atomic<uint64_t> state {0};
	};
	EvictionProgress eviction_progress;
};

} // namespace duckdb
