#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/heap.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/block_allocator.hpp"
#include "iresearch/storage/buffer/session_memory.hpp"
#include "iresearch/storage/object_cache.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/utils/system_compiler.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/base/optimization.h>

#include <optional>
#include <utility>

namespace duckdb {

namespace {

struct QueueGroup {
	idx_t first;
	idx_t count;
	const char *name;

	constexpr idx_t End() const noexcept {
		return first + count;
	}
};

constexpr QueueGroup kBlocks {0, 1, "BLOCK_AND_EXTERNAL_FILE"};
constexpr QueueGroup kRemoteFiles {kBlocks.End(), 1, "REMOTE_FILE"};
constexpr QueueGroup kManagedBuffers {kRemoteFiles.End(), 6, "MANAGED_BUFFER"};
constexpr QueueGroup kTinyBuffers {kManagedBuffers.End(), 1, "TINY_BUFFER"};
constexpr std::array kQueueGroups {kBlocks, kRemoteFiles, kManagedBuffers, kTinyBuffers};
constexpr idx_t kPoolStripes = 64;
constexpr idx_t kSessionStripes = 8;

const QueueGroup &QueueGroupFor(const BlockMemory &memory) {
	switch (memory.GetBufferType()) {
	case FileBufferType::BLOCK:
		return kBlocks;
	case FileBufferType::EXTERNAL_FILE:
		return memory.KeepsCopy() ? kRemoteFiles : kBlocks;
	case FileBufferType::MANAGED_BUFFER:
		return kManagedBuffers;
	case FileBufferType::TINY_BUFFER:
		return kTinyBuffers;
	}
	SDB_UNREACHABLE();
}

idx_t QueueIndex(const BlockMemory &memory) {
	const auto &group = QueueGroupFor(memory);
	const auto priority = memory.GetEvictionQueueIndex();
	return priority < group.count ? group.End() - priority - 1 : group.first;
}

}

//! A clock over the loaded blocks of one type and priority. Pins and unpins never touch it: a block joins it once
//! it is loaded and leaves it once it is unloaded or destroyed. Eviction moves the hand past pinned blocks and gives
//! used blocks one more round. Blocks join the stripe of the CPU they are loaded on, so threads that allocate and
//! free blocks at once take different locks; eviction goes around the stripes in turn.
struct EvictionQueue {
public:
	EvictionQueue(idx_t stripe_count, bool counts_bytes_p) : stripes(stripe_count), counts_bytes(counts_bytes_p) {
	}

	void Add(BlockMemory &memory, EvictionSlot &place) {
		const auto index = TaskScheduler::GetEstimatedCPUId() % stripes.size();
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
		place = {this, static_cast<uint32_t>(index), static_cast<uint32_t>(slot)};
		stripe.blocks.store(stripe.blocks.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
		stripe.insertions.store(stripe.insertions.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
		if (counts_bytes) {
			memory.queue_bytes = memory.GetMemoryUsage();
			bytes.fetch_add(memory.queue_bytes, std::memory_order_relaxed);
		}
	}

	void Remove(BlockMemory &memory, EvictionSlot &place) {
		auto &stripe = stripes[place.stripe];
		absl::MutexLock guard(stripe.lock);
		D_ASSERT(stripe.slots[place.slot] == &memory);
		stripe.slots[place.slot] = nullptr;
		stripe.free_slots.push_back(place.slot);
		place.queue = nullptr;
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
		const idx_t round = GetApproximateSize() + stripes.size();
		if (budget == DConstants::INVALID_INDEX) {
			budget = 3 * round;
		}
		while (budget > 0) {
			auto &stripe = stripes[next_stripe.load(std::memory_order_relaxed) % stripes.size()];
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
						next_stripe.fetch_add(1, std::memory_order_relaxed);
						return victim;
					}
				}
			}
			budget -= budget > 0;
			next_stripe.fetch_add(1, std::memory_order_relaxed);
		}
		return nullptr;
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

private:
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
	std::vector<Stripe> stripes;
	//! The stripe eviction looks at
	std::atomic<idx_t> next_stripe {0};
	const bool counts_bytes;
	std::atomic<idx_t> bytes {0};
};

BufferPool &BufferPool::Get() {
	static absl::NoDestructor<BufferPool> pool;
	return *pool;
}

Allocator &BufferAllocator::Get() {
	return BufferPool::Get().GetBufferAllocator();
}

BufferPool::BufferPool()
    : root(DBConfig::DefaultMaxMemory(*FileSystem::CreateLocal())),
      buffer_allocator(&root),
      allocator_bulk_deallocation_flush_threshold(DBConfigOptions().allocator_bulk_deallocation_flush_threshold),
      external_file_cache_min_memory(DBConfigOptions().external_file_cache_min_memory),
      temporary_memory_manager(std::make_unique<TemporaryMemoryManager>()), block_allocator(BlockAllocator::Get()) {
	queues.reserve(kQueueGroups.back().End());
	for (const auto &group : kQueueGroups) {
		SDB_ASSERT(group.first == queues.size());
		for (idx_t i = group.first; i < group.End(); ++i) {
			queues.push_back(std::make_unique<EvictionQueue>(kPoolStripes, i == kRemoteFiles.first));
		}
	}
}

SessionMemory::SessionMemory(SharedBudget &root) : budget(root, SharedBudget::kUnlimited, this) {
	queues.reserve(kManagedBuffers.count);
	for (idx_t i = 0; i < kManagedBuffers.count; ++i) {
		queues.push_back(std::make_unique<EvictionQueue>(kSessionStripes, false));
	}
}

SessionMemory::~SessionMemory() = default;

SessionMemoryLimit::~SessionMemoryLimit() {
	if (auto *memory = _memory.load()) {
		BufferPool::Get().CloseSession(*memory);
	}
}

void SessionMemoryLimit::Set(idx_t limit) {
	auto *memory = _memory.load();
	if (!memory) {
		if (limit == SharedBudget::kUnlimited) {
			return;
		}
		auto &pool = BufferPool::Get();
		auto &opened = pool.OpenSession();
		if (_memory.compare_exchange_strong(memory, &opened)) {
			memory = &opened;
		} else {
			pool.CloseSession(opened);
		}
	}
	memory->budget.SetLimit(limit);
}

SessionMemory &BufferPool::OpenSession() {
	const absl::MutexLock guard(sessions_lock);
	const auto idle = absl::c_find_if(closed_sessions, [](const auto *session) { return session->IsIdle(); });
	if (idle == closed_sessions.end()) {
		return *sessions.emplace_back(std::make_unique<SessionMemory>(root));
	}
	auto &session = **idle;
	*idle = closed_sessions.back();
	closed_sessions.pop_back();
	return session;
}

void BufferPool::CloseSession(SessionMemory &session) {
	session.budget.SetLimit(SharedBudget::kUnlimited);
	const absl::MutexLock guard(sessions_lock);
	closed_sessions.push_back(&session);
}

void BufferPool::OpenDatabase(DBConfig &config) {
	absl::MutexLock guard(limit_lock);
	const DBConfigOptions defaults;
	auto &options = config.options;
	block_allocator.ValidateSize(options.block_allocator_size);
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
	block_allocator.Resize(options.block_allocator_size, true);
	options.maximum_memory = GetMaxMemory();
	open_databases++;
}

void BufferPool::CloseDatabase() {
	absl::MutexLock guard(limit_lock);
	D_ASSERT(open_databases > 0);
	if (--open_databases == 0) {
		block_allocator.FlushAll();
		Heap::SetBackgroundThreads(false);
	}
}

void BufferPool::AddBlock(BlockMemory &memory) {
	if (memory.GetBufferType() == FileBufferType::TINY_BUFFER || memory.pool_slot.queue) {
		return;
	}
	const auto index = QueueIndex(memory);
	queues[index]->Add(memory, memory.pool_slot);
	if (auto *session = memory.budget.Session()) {
		session->queues[index - kManagedBuffers.first]->Add(memory, memory.session_slot);
	}
}

void BufferPool::RemoveBlock(BlockMemory &memory) {
	for (auto *place : {&memory.pool_slot, &memory.session_slot}) {
		if (place->queue) {
			place->queue->Remove(memory, *place);
		}
	}
}

void BufferPool::CountEviction(const BlockMemory &memory) {
	evictions_per_tag[uint8_t(memory.GetMemoryTag())].fetch_add(1, std::memory_order_relaxed);
}

void BufferPool::ThrowEvictedDataUnderflow(idx_t size, idx_t evicted) {
	throw InternalException("Released %llu evicted bytes, but only %llu were evicted", size, evicted);
}

idx_t BufferPool::GetEvictions(MemoryTag tag) const {
	return evictions_per_tag[uint8_t(tag)].load(std::memory_order_relaxed);
}

SharedBudget::Failure BufferPool::TryCharge(SharedBudget &account, MemoryTag tag, idx_t bytes) noexcept {
	const auto slot = SharedCounter::SlotIndex();
	if (const auto failure = account.TryCharge(bytes, slot)) {
		return failure;
	}
	tag_usage[slot].bytes[static_cast<uint8_t>(tag)].fetch_add(bytes, std::memory_order_relaxed);
	return {};
}

void BufferPool::Charge(SharedBudget &account, MemoryTag tag, idx_t bytes) {
	const auto charge = [&] {
		return TryCharge(account, tag, bytes);
	};
	if (charge()) [[unlikely]] {
		ReclaimOrThrow(bytes, charge);
	}
}

void BufferPool::ReclaimOrThrow(idx_t bytes, TryChargeFunction charge) {
	if (const auto failure = Reclaim(charge, {}, bytes)) {
		throw OutOfMemoryException("failed to allocate data of size %s (%s)",
		                           StringUtil::BytesToHumanReadableString(bytes), failure.full->Usage());
	}
}

void BufferPool::Free(SharedBudget &account, MemoryTag tag, idx_t bytes) noexcept {
	const auto slot = SharedCounter::SlotIndex();
	account.Free(bytes, slot);
	tag_usage[slot].bytes[static_cast<uint8_t>(tag)].fetch_sub(bytes, std::memory_order_relaxed);
}

idx_t BufferPool::GetTagMemory(MemoryTag tag) const noexcept {
	idx_t total = 0;
	for (const auto &slot : tag_usage) {
		total += slot.bytes[static_cast<uint8_t>(tag)].load(std::memory_order_relaxed);
	}
	return static_cast<int64_t>(total) < 0 ? 0 : total;
}

SharedBudget::Failure BufferPool::Reclaim(TryChargeFunction charge, const GlobalObjectCache::Handle &requester,
                                          idx_t bytes) {
	return EvictUntil(bytes, charge, [&](SharedBudget::Failure failure, EvictionGenerations seen) {
		FlushOnBulkDeallocation();
		try {
			return EvictAny(QueryContext(), failure, seen, requester);
		} catch (const IOException &e) {
			throw OutOfMemoryException("failed to free %s of memory: %s",
			                           StringUtil::BytesToHumanReadableString(failure.missing),
			                           ErrorData(e).RawMessage());
		}
	});
}

SharedBudget::Failure
BufferPool::EvictUntil(idx_t bytes, TryChargeFunction charge,
                       absl::FunctionRef<bool(SharedBudget::Failure failure, EvictionGenerations seen)> evict) {
	SessionMemory *session = nullptr;
	while (true) {
		const EvictionGenerations seen {block_progress.Generation(), cache_progress.Generation(),
		                                session ? session->progress.Generation() : 0};
		const auto failure = charge();
		if (!failure || bytes > failure.full->Limit()) {
			return failure;
		}
		if (failure.full != &root) {
			auto *full = failure.full->Session();
			if (!full) {
				return failure;
			}
			if (!session) {
				session = full;
				continue;
			}
		}
		SDB_PARK_ONCE_ON_FAILURE("eviction_before_look");
		if (!evict(failure, seen)) {
			return charge();
		}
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

std::expected<BufferPoolReservation, SharedBudget::Failure>
BufferPool::EvictBlocks(const DatabaseInstance &requester, QueryContext context, SharedBudget &budget, MemoryTag tag,
                        idx_t extra_memory, std::unique_ptr<FileBuffer> *buffer) {
	FlushOnBulkDeallocation();
	BufferPoolReservation reservation {&budget, tag};
	const auto charge = [&] {
		return reservation.TryResize(extra_memory);
	};
	const auto evict = [&](SharedBudget::Failure failure, EvictionGenerations seen) {
		using Handle = GlobalObjectCache::Handle;
		auto client = context.GetClientContext();
		return EvictAny(context, failure, seen, client ? Handle(*client) : Handle(requester), extra_memory,
		                buffer && !*buffer ? buffer : nullptr);
	};
	if (const auto failure = EvictUntil(extra_memory, charge, evict)) {
		return std::unexpected {failure};
	}
	FlushAfterAllocation(extra_memory);
	return reservation;
}

void BufferPool::FlushAfterAllocation(idx_t bytes) {
	if (bytes > allocator_bulk_deallocation_flush_threshold) {
		FlushAllocator(bytes);
	}
}

EvictionProgress::Scope::~Scope() {
	progress.state.fetch_add((reclaimed ? kGeneration : 0) - 1, std::memory_order_release);
	progress.state.notify_all();
}

uint64_t EvictionProgress::Generation() const {
	return state.load(std::memory_order_acquire) / kGeneration;
}

bool EvictionProgress::Await(uint64_t generation) const {
	while (true) {
		const auto now = state.load(std::memory_order_acquire);
		if (now / kGeneration != generation) {
			return true;
		}
		if (now % kGeneration == 0) {
			return false;
		}
		state.wait(now, std::memory_order_acquire);
	}
}

bool BufferPool::EvictAny(QueryContext context, SharedBudget::Failure failure, EvictionGenerations seen,
                          const GlobalObjectCache::Handle &requester, idx_t reuse_size,
                          std::unique_ptr<FileBuffer> *buffer) {
	EvictionRequest request {context, reuse_size, buffer, {}};
	const auto bytes = failure.missing;
	if (auto *session = failure.full->Session()) {
		if (EvictSession(request, *session, bytes) || session->progress.Await(seen.session)) {
			return true;
		}
	} else if (EvictQueues(request, bytes) || block_progress.Await(seen.blocks) ||
	           GlobalObjectCache::Get().EvictToReduceMemory(bytes, requester) || cache_progress.Await(seen.cache)) {
		return true;
	}
	if (request.spill_error) {
		std::rethrow_exception(request.spill_error);
	}
	return false;
}

idx_t BufferPool::EvictQueues(EvictionRequest &request, idx_t bytes) {
	auto &remote_files = *queues[kRemoteFiles.first];
	const auto remote_floor = GetExternalFileCacheMinMemory();
	idx_t freed = 0;
	for (auto &queue : queues) {
		const auto keep = queue.get() == &remote_files ? remote_floor : 0;
		freed += EvictQueue(request, *queue, bytes - freed, keep);
		if (freed >= bytes || (request.buffer && *request.buffer)) {
			return freed;
		}
	}
	if (remote_floor > 0 && remote_files.GetBytes() > 0) {
		freed += EvictQueue(request, remote_files, bytes - freed, 0);
	}
	return freed;
}

idx_t BufferPool::EvictSession(EvictionRequest &request, SessionMemory &session, idx_t bytes) {
	idx_t freed = 0;
	for (auto &queue : session.queues) {
		freed += EvictQueue(request, *queue, bytes - freed, 0);
		if (freed >= bytes || (request.buffer && *request.buffer)) {
			break;
		}
	}
	return freed;
}

idx_t BufferPool::EvictQueue(EvictionRequest &request, EvictionQueue &queue, idx_t bytes, idx_t keep) {
	idx_t freed = 0;
	idx_t budget = DConstants::INVALID_INDEX;
	while (freed < bytes && (keep == 0 || queue.GetBytes() > keep)) {
		auto victim = queue.NextVictim(budget);
		if (!victim) {
			break;
		}
		EvictionProgress::Scope scope(block_progress);
		std::optional<EvictionProgress::Scope> session_scope;
		if (auto *session = victim->budget.Session()) {
			session_scope.emplace(session->progress);
		}
		auto lock = victim->TryGetLock();
		if (!lock || !victim->CanUnload()) {
			continue;
		}
		const auto size = victim->GetMemoryUsage();
		std::unique_ptr<FileBuffer> unloaded;
		try {
			unloaded = victim->UnloadAndTakeBlock(lock, request.context);
		} catch (const OutOfMemoryException &) {
			if (!request.spill_error) {
				request.spill_error = std::current_exception();
			}
			continue;
		}
		if (!unloaded) {
			continue;
		}
		scope.reclaimed = true;
		if (session_scope) {
			session_scope->reclaimed = true;
		}
		CountEviction(*victim);
		freed += size;
		if (request.buffer && unloaded->OwnsInternalBuffer() && unloaded->AllocSize() == request.reuse_size) {
			*request.buffer = std::move(unloaded);
			break;
		}
	}
	return freed;
}

void BufferPool::SetLimit(idx_t limit, const char *exception_postscript) {
	{
		absl::MutexLock guard(limit_lock);
		ChangeLimit(limit, exception_postscript);
	}
	block_allocator.FlushAll();
}

void BufferPool::ChangeLimit(idx_t limit, const char *exception_postscript) {
	const auto charge = [&]() -> SharedBudget::Failure {
		const auto missing = root.TrySetLimit(limit);
		return {missing ? &root : nullptr, missing};
	};
	if (Reclaim(charge)) {
		throw OutOfMemoryException(
		    "Failed to change memory limit to %lld: could not free up enough memory for the new limit%s", limit,
		    exception_postscript);
	}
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
	std::vector<EvictionQueueInformation> result;
	result.reserve(queues.size());
	for (const auto &group : kQueueGroups) {
		for (idx_t i = group.first; i < group.End(); ++i) {
			const auto &queue = *queues[i];
			result.emplace_back(i, group.name, queue.GetApproximateSize(), queue.GetTotalInsertions());
		}
	}
	return result;
}

} // namespace duckdb
