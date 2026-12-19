#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/heap.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/block_allocator.hpp"
#include "iresearch/storage/object_cache.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/base/optimization.h>
#include <absl/cleanup/cleanup.h>

#include <utility>

namespace duckdb {

static constexpr idx_t REMOTE_FILE_QUEUE_TYPE = 1;

static idx_t EvictionQueueTypeIdx(const BlockMemory &memory) {
	switch (memory.GetBufferType()) {
	case FileBufferType::BLOCK:
		return 0; // Evict these first (cheap, just free)
	case FileBufferType::EXTERNAL_FILE:
		return memory.KeepsCopy() ? REMOTE_FILE_QUEUE_TYPE : 0;
	case FileBufferType::MANAGED_BUFFER:
		return 2; // Then these (have to write to storage)
	case FileBufferType::TINY_BUFFER:
		return 3; // Evict tiny buffers last (last resort)
	default:
		throw InternalException("Unknown FileBufferType in EvictionQueueTypeIdx");
	}
}

static std::vector<FileBufferType> EvictionQueueTypeIdxToFileBufferTypes(const idx_t &queue_type_idx) {
	switch (queue_type_idx) {
	case 0:
		return {FileBufferType::BLOCK, FileBufferType::EXTERNAL_FILE};
	case REMOTE_FILE_QUEUE_TYPE:
		return {FileBufferType::EXTERNAL_FILE};
	case 2:
		return {FileBufferType::MANAGED_BUFFER};
	case 3:
		return {FileBufferType::TINY_BUFFER};
	default:
		throw InternalException("Unknown queue type index in EvictionQueueTypeIdxToFileBufferTypes");
	}
}

//! A clock over the loaded blocks of one type and priority. Pins and unpins never touch it: a block joins it once
//! it is loaded and leaves it once it is unloaded or destroyed. Eviction moves the hand past pinned blocks and gives
//! used blocks one more round. Blocks join the stripe of the CPU they are loaded on, so threads that allocate and
//! free blocks at once take different locks; eviction goes around the stripes in turn.
struct EvictionQueue {
public:
	EvictionQueue(const std::vector<FileBufferType> &file_buffer_types_p, bool counts_bytes_p)
	    : file_buffer_types(file_buffer_types_p), counts_bytes(counts_bytes_p) {
	}

	void Add(BlockMemory &memory) {
		const auto index = TaskScheduler::GetEstimatedCPUId() % STRIPES;
		auto &stripe = stripes[index];
		absl::MutexLock guard(stripe.lock);
		idx_t slot;
		if (stripe.free_slots.empty()) {
			slot = stripe.slots.size();
			stripe.slots.push_back(&memory);
		} else {
			slot = stripe.free_slots.back();
			stripe.free_slots.pop_back();
			stripe.slots[slot] = &memory;
		}
		memory.queue = this;
		memory.queue_stripe = index;
		memory.queue_slot = slot;
		stripe.blocks.store(stripe.blocks.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
		stripe.insertions.store(stripe.insertions.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
		if (counts_bytes) {
			memory.queue_bytes = memory.GetMemoryUsage();
			bytes.fetch_add(memory.queue_bytes, std::memory_order_relaxed);
		}
	}

	void Remove(BlockMemory &memory) {
		auto &stripe = stripes[memory.queue_stripe];
		absl::MutexLock guard(stripe.lock);
		D_ASSERT(stripe.slots[memory.queue_slot] == &memory);
		stripe.slots[memory.queue_slot] = nullptr;
		stripe.free_slots.push_back(memory.queue_slot);
		memory.queue = nullptr;
		stripe.blocks.store(stripe.blocks.load(std::memory_order_relaxed) - 1, std::memory_order_relaxed);
		if (counts_bytes) {
			bytes.fetch_sub(memory.queue_bytes, std::memory_order_relaxed);
		}
	}

	//! The next block to evict, or nothing once the budget is spent: each block and each stripe passed costs one. A
	//! budget of INVALID_INDEX starts at three rounds of the clock: the first clears the marks of used blocks, the
	//! second evicts them, and the third takes unpinned blocks marked again since, so pins that keep marking blocks
	//! cannot leave the eviction without a victim while unpinned blocks are loaded.
	std::shared_ptr<BlockMemory> NextVictim(idx_t &budget) {
		const idx_t round = GetApproximateSize() + STRIPES;
		if (budget == DConstants::INVALID_INDEX) {
			budget = 3 * round;
		}
		while (budget > 0) {
			auto &stripe = stripes[next_stripe.load(std::memory_order_relaxed) % STRIPES];
			{
				absl::MutexLock guard(stripe.lock);
				// Go around this stripe once, then on to the next.
				for (idx_t passed = 0; passed < stripe.slots.size() && budget > 0; passed++) {
					stripe.hand = stripe.hand + 1 < stripe.slots.size() ? stripe.hand + 1 : 0;
					auto memory = stripe.slots[stripe.hand];
					if (!memory) {
						continue;
					}
					budget--;
					if (!memory->IsUnpinnedAndLoaded() || (budget >= round && memory->TakeReferenced())) {
						continue;
					}
					// A block being destroyed waits for the lock to leave the queue, and cannot be locked anymore.
					auto victim = memory->weak_from_this().lock();
					if (victim) {
						return victim;
					}
				}
			}
			budget -= budget > 0;
			next_stripe.fetch_add(1, std::memory_order_relaxed);
		}
		return nullptr;
	}

	bool HasFileBufferType(const FileBufferType &type) const {
		return absl::c_linear_search(file_buffer_types, type);
	}
	idx_t GetApproximateSize() const {
		idx_t result = 0;
		for (auto &stripe : stripes) {
			result += stripe.blocks.load(std::memory_order_relaxed);
		}
		return result;
	}
	idx_t GetBytes() const {
		D_ASSERT(counts_bytes);
		return bytes.load(std::memory_order_relaxed);
	}
	idx_t GetTotalInsertions() const {
		idx_t result = 0;
		for (auto &stripe : stripes) {
			result += stripe.insertions.load(std::memory_order_relaxed);
		}
		return result;
	}

public:
	//! The type of the buffers in this queue (for verification only)
	const std::vector<FileBufferType> file_buffer_types;

private:
	static constexpr idx_t STRIPES = 64;
	struct ABSL_CACHELINE_ALIGNED Stripe {
		absl::Mutex lock;
		//! The blocks in the stripe, and the slots of blocks that left it
		std::vector<optional_ptr<BlockMemory>> slots ABSL_GUARDED_BY(lock);
		std::vector<idx_t> free_slots ABSL_GUARDED_BY(lock);
		//! The clock hand
		idx_t hand ABSL_GUARDED_BY(lock) = 0;
		//! Written under the lock, read without it
		std::atomic<idx_t> blocks {0};
		std::atomic<idx_t> insertions {0};
	};
	std::array<Stripe, STRIPES> stripes;
	//! The stripe eviction looks at
	std::atomic<idx_t> next_stripe {0};
	const bool counts_bytes;
	std::atomic<idx_t> bytes {0};
};

template <size_t... TAGS>
static std::array<SharedBudget, sizeof...(TAGS)> MakeTagAccounts(SharedBudget &root, std::index_sequence<TAGS...>) {
	return {{(static_cast<void>(TAGS), SharedBudget(root, SharedBudget::kUnlimited))...}};
}

BufferPool &BufferPool::Get() {
	static absl::NoDestructor<BufferPool> pool;
	return *pool;
}

Allocator &BufferAllocator::Get() {
	return BufferPool::Get().GetBufferAllocator();
}

BufferPool::BufferPool()
    : eviction_queue_sizes({BLOCK_AND_EXTERNAL_FILE_QUEUE_SIZE, REMOTE_FILE_QUEUE_SIZE, MANAGED_BUFFER_QUEUE_SIZE,
                            TINY_BUFFER_QUEUE_SIZE}),
      tag_accounts(MakeTagAccounts(root, std::make_index_sequence<MEMORY_TAG_COUNT>())),
      buffer_allocator(Account(MemoryTag::ALLOCATOR)),
      allocator_bulk_deallocation_flush_threshold(DBConfigOptions().allocator_bulk_deallocation_flush_threshold),
      external_file_cache_min_memory(DBConfigOptions().external_file_cache_min_memory),
      temporary_memory_manager(std::make_unique<TemporaryMemoryManager>()), block_allocator(BlockAllocator::Get()) {
	root.SetLimit(DBConfig::DefaultMaxMemory(*FileSystem::CreateLocal()));
	for (idx_t queue_type_idx = 0; queue_type_idx < EVICTION_QUEUE_TYPES; queue_type_idx++) {
		const auto types = EvictionQueueTypeIdxToFileBufferTypes(queue_type_idx);
		const auto &type_queue_size = eviction_queue_sizes[queue_type_idx];
		for (idx_t queue_idx = 0; queue_idx < type_queue_size; queue_idx++) {
			queues.push_back(std::make_unique<EvictionQueue>(types, queue_type_idx == REMOTE_FILE_QUEUE_TYPE));
		}
	}
}

void BufferPool::OpenDatabase(DBConfig &config) {
	absl::MutexLock guard(limit_lock);
	const DBConfigOptions defaults;
	auto &options = config.options;
	const bool first = open_databases == 0;
	if (first && options.maximum_memory == defaults.maximum_memory) {
		options.maximum_memory = DBConfig::DefaultMaxMemory(*config.file_system);
	}
	if (options.maximum_memory != defaults.maximum_memory && options.maximum_memory != GetMaxMemory()) {
		ChangeLimit(options.maximum_memory, "");
	}
	if (first || options.allocator_bulk_deallocation_flush_threshold !=
	                 defaults.allocator_bulk_deallocation_flush_threshold) {
		SetAllocatorBulkDeallocationFlushThreshold(options.allocator_bulk_deallocation_flush_threshold);
	}
	if (first || options.external_file_cache_min_memory != defaults.external_file_cache_min_memory) {
		SetExternalFileCacheMinMemory(options.external_file_cache_min_memory);
	}
	if (options.block_allocator_size > block_allocator.GetPhysicalMemorySize()) {
		block_allocator.Resize(options.block_allocator_size);
	}
	options.maximum_memory = GetMaxMemory();
	open_databases++;
}

void BufferPool::CloseDatabase() {
	absl::MutexLock guard(limit_lock);
	D_ASSERT(open_databases > 0);
	if (--open_databases == 0) {
		Heap::SetBackgroundThreads(false);
	}
}

void BufferPool::AddBlock(BlockMemory &memory) {
	if (memory.GetBufferType() == FileBufferType::TINY_BUFFER || memory.queue) {
		return;
	}
	GetEvictionQueueForBlockMemory(memory).Add(memory);
}

void BufferPool::RemoveBlock(BlockMemory &memory) {
	if (memory.queue) {
		memory.queue->Remove(memory);
	}
}

void BufferPool::CountEviction(const BlockMemory &memory) {
	evictions_per_tag[uint8_t(memory.GetMemoryTag())].fetch_add(1, std::memory_order_relaxed);
}

idx_t BufferPool::GetEvictions(MemoryTag tag) const {
	return evictions_per_tag[uint8_t(tag)].load(std::memory_order_relaxed);
}

EvictionQueue &BufferPool::GetEvictionQueueForBlockMemory(const BlockMemory &memory) {
	const auto &handle_buffer_type = memory.GetBufferType();

	// Get offset into eviction queues for this FileBufferType
	idx_t queue_index = 0;
	const auto handle_queue_type_idx = EvictionQueueTypeIdx(memory);
	for (idx_t type_idx = 0; type_idx < handle_queue_type_idx; type_idx++) {
		queue_index += eviction_queue_sizes[type_idx];
	}

	const auto &queue_size = eviction_queue_sizes[handle_queue_type_idx];
	// Adjust if eviction_queue_idx is set (idx == 0 -> add at back, idx >= queue_size -> add at front)
	auto eviction_queue_idx = memory.GetEvictionQueueIndex();
	if (eviction_queue_idx < queue_size) {
		queue_index += queue_size - eviction_queue_idx - 1;
	}

	D_ASSERT(queues[queue_index]->HasFileBufferType(handle_buffer_type));
	return *queues[queue_index];
}

bool BufferPool::ReclaimMemory(idx_t bytes, const DatabaseInstance *requester) {
	FlushOnBulkDeallocation();
	try {
		return EvictAny(QueryContext(), bytes, requester);
	} catch (const IOException &e) {
		throw OutOfMemoryException("failed to free %s of memory: %s", StringUtil::BytesToHumanReadableString(bytes),
		                           ErrorData(e).RawMessage());
	}
}

idx_t BufferPool::GetUsedMemory(bool flush) const {
	return flush ? root.Used() : root.Estimate();
}

idx_t BufferPool::GetMaxMemory() const {
	return root.Limit();
}

idx_t BufferPool::GetOperatorMemoryLimit() const {
	return GetMaxMemory();
}

TemporaryMemoryManager &BufferPool::GetTemporaryMemoryManager() {
	return *temporary_memory_manager;
}

BufferPool::EvictionResult BufferPool::EvictBlocks(const DatabaseInstance &requester, QueryContext context, MemoryTag tag,
                                                   idx_t extra_memory, std::unique_ptr<FileBuffer> *buffer) {
	FlushOnBulkDeallocation();
	TempBufferPoolReservation r(tag, 0);
	if (extra_memory > GetMaxMemory()) {
		return {false, std::move(r)};
	}
	while (const auto missing = Account(tag).TryCharge(extra_memory)) {
		if (!EvictAny(context, missing, &requester, extra_memory, buffer && !*buffer ? buffer : nullptr)) {
			return {false, std::move(r)};
		}
	}
	r.size = extra_memory;
	if (extra_memory > allocator_bulk_deallocation_flush_threshold) {
		FlushAllocator(extra_memory);
	}
	return {true, std::move(r)};
}

bool BufferPool::EvictAny(QueryContext context, idx_t bytes, const DatabaseInstance *requester, idx_t reuse_size,
                          std::unique_ptr<FileBuffer> *buffer) {
	// Evict object cache, which is usually used to cache metadata and configs, when flushing buffer blocks alone is not
	// enough to limit overall memory consumption.
	return EvictOrAwait(context, bytes, reuse_size, buffer) ||
	       GlobalObjectCache::Get().EvictToReduceMemory(bytes, requester) != 0;
}

bool BufferPool::EvictOrAwait(QueryContext context, idx_t bytes, idx_t reuse_size,
                              std::unique_ptr<FileBuffer> *buffer) {
	const auto before = eviction_progress.load(std::memory_order_acquire);
	if (EvictQueues(context, bytes, reuse_size, buffer) != 0) {
		return true;
	}
	while (true) {
		const auto now = eviction_progress.load(std::memory_order_acquire);
		if (now / FINISHED_EVICTION != before / FINISHED_EVICTION) {
			return true;
		}
		if (now % FINISHED_EVICTION == 0) {
			return false;
		}
		eviction_progress.wait(now, std::memory_order_acquire);
	}
}

idx_t BufferPool::EvictQueues(QueryContext context, idx_t bytes, idx_t reuse_size,
                              std::unique_ptr<FileBuffer> *buffer) {
	auto &remote_files = *queues[BLOCK_AND_EXTERNAL_FILE_QUEUE_SIZE];
	const auto remote_floor = GetExternalFileCacheMinMemory();
	idx_t freed = 0;
	for (auto &queue : queues) {
		const auto keep = queue.get() == &remote_files ? remote_floor : 0;
		freed += EvictQueue(context, *queue, bytes - freed, keep, reuse_size, buffer);
		if (freed >= bytes || (buffer && *buffer)) {
			return freed;
		}
	}
	if (remote_floor > 0 && remote_files.GetBytes() > 0) {
		freed += EvictQueue(context, remote_files, bytes - freed, 0, reuse_size, buffer);
	}
	return freed;
}

idx_t BufferPool::EvictQueue(QueryContext context, EvictionQueue &queue, idx_t bytes, idx_t keep, idx_t reuse_size,
                             std::unique_ptr<FileBuffer> *buffer) {
	idx_t freed = 0;
	idx_t budget = DConstants::INVALID_INDEX;
	while (freed < bytes && (keep == 0 || queue.GetBytes() > keep)) {
		auto victim = queue.NextVictim(budget);
		if (!victim) {
			break;
		}
		auto lock = victim->TryGetLock();
		if (!lock || !victim->CanUnload()) {
			continue;
		}
		eviction_progress.fetch_add(RUNNING_EVICTION, std::memory_order_relaxed);
		absl::Cleanup finish = [&] {
			eviction_progress.fetch_add(FINISHED_EVICTION - RUNNING_EVICTION, std::memory_order_release);
			eviction_progress.notify_all();
		};
		const auto size = victim->GetMemoryUsage();
		const auto &victim_buffer = *victim->GetBuffer(lock);
		if (buffer && victim_buffer.OwnsInternalBuffer() && victim_buffer.AllocSize() == reuse_size) {
			// we can re-use the memory directly
			*buffer = victim->UnloadAndTakeBlock(lock, context);
			if (*buffer) {
				CountEviction(*victim);
				return freed + size;
			}
			continue;
		}
		victim->Unload(lock, context);
		if (victim->IsUnloaded()) {
			CountEviction(*victim);
			freed += size;
		}
	}
	return freed;
}

bool BufferPool::ShrinkTo(idx_t limit) {
	for (auto used = root.Used(); used > limit; used = root.Used()) {
		if (!EvictAny(QueryContext(), used - limit)) {
			return false;
		}
	}
	return true;
}

void BufferPool::SetLimit(idx_t limit, const char *exception_postscript) {
	{
		absl::MutexLock guard(limit_lock);
		ChangeLimit(limit, exception_postscript);
	}
	block_allocator.FlushAll();
}

void BufferPool::ChangeLimit(idx_t limit, const char *exception_postscript) {
	const auto shrink = [&] {
		if (!ShrinkTo(limit)) {
			throw OutOfMemoryException(
			    "Failed to change memory limit to %lld: could not free up enough memory for the new limit%s", limit,
			    exception_postscript);
		}
	};
	// try to evict until the limit is reached
	shrink();
	const auto old_limit = GetMaxMemory();
	// set the global maximum memory to the new limit if successful
	root.SetLimit(limit);
	absl::Cleanup restore = [&] {
		root.SetLimit(old_limit);
	};
	// evict again
	shrink();
	std::move(restore).Cancel();
	GlobalObjectCache::Get().FollowMemoryLimit(limit);
}

void BufferPool::SetAllocatorBulkDeallocationFlushThreshold(idx_t threshold) {
	allocator_bulk_deallocation_flush_threshold = threshold;
}

idx_t BufferPool::GetAllocatorBulkDeallocationFlushThreshold() const {
	return allocator_bulk_deallocation_flush_threshold;
}

void BufferPool::SetExternalFileCacheMinMemory(idx_t size) {
	external_file_cache_min_memory = size;
}

idx_t BufferPool::GetExternalFileCacheMinMemory() const {
	const auto size = external_file_cache_min_memory.load(std::memory_order_relaxed);
	if (size == DConstants::INVALID_INDEX) {
		return GetMaxMemory() / EXTERNAL_FILE_CACHE_MIN_MEMORY_DIVISOR;
	}
	return size;
}

idx_t BufferPool::GetBulkDeallocationFlushThreshold() const {
	// freed memory that the allocator still holds must stay a small fraction of the memory limit
	return GetMaxMemory() / BULK_DEALLOCATION_FLUSH_DIVISOR;
}

void BufferPool::FlushAllocator(const optional_idx extra_memory) {
	block_allocator.FlushAll(extra_memory);
}

void BufferPool::FlushOnBulkDeallocation() {
	const auto threshold = GetBulkDeallocationFlushThreshold();
	const auto deallocated = block_allocator.GetDeallocatedSinceFlush();
	if (deallocated < threshold) {
		return;
	}
	// freed memory that the allocator still holds only matters once it could push us past the memory limit
	const auto used_memory = GetUsedMemory(false);
	const auto maximum = GetMaxMemory();
	if (used_memory + deallocated <= maximum) {
		return;
	}
	const auto claimed = block_allocator.ClaimDeallocated(threshold);
	if (claimed == 0) {
		return;
	}
	const auto unpurged = Heap::UnpurgedBytes();
	if (unpurged.IsValid() && used_memory + unpurged.GetIndex() <= maximum) {
		block_allocator.AddDeallocated(unpurged.GetIndex());
		return;
	}
	FlushAllocator(claimed);
}

std::vector<EvictionQueueInformation> BufferPool::GetEvictionQueueInfo() const {
	static const char *QUEUE_TYPE_NAMES[] = {"BLOCK_AND_EXTERNAL_FILE", "REMOTE_FILE", "MANAGED_BUFFER", "TINY_BUFFER"};
	std::vector<EvictionQueueInformation> result;
	idx_t global_queue_index = 0;
	for (idx_t type_idx = 0; type_idx < EVICTION_QUEUE_TYPES; type_idx++) {
		const auto &type_queue_size = eviction_queue_sizes[type_idx];
		for (idx_t local_queue_idx = 0; local_queue_idx < type_queue_size; local_queue_idx++) {
			auto &queue = *queues[global_queue_index];
			EvictionQueueInformation info;
			info.queue_index = global_queue_index;
			info.queue_type = QUEUE_TYPE_NAMES[type_idx];
			info.approximate_size = queue.GetApproximateSize();
			info.total_insertions = queue.GetTotalInsertions();
			result.push_back(std::move(info));
			global_queue_index++;
		}
	}
	return result;
}

} // namespace duckdb
