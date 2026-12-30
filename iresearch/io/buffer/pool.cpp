////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/io/buffer/pool.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/base/optimization.h>

#include <algorithm>
#include <array>
#include <span>
#include <utility>

#include "iresearch/io/buffer/block_allocator.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/releasable_memory.hpp"
#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/memory/heap.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {
namespace {

struct QueueGroup {
  idx_t first;
  idx_t count;
  const char* name;

  constexpr idx_t End() const noexcept { return first + count; }
};

constexpr QueueGroup kBlocks{0, 1, "BLOCK_AND_EXTERNAL_FILE"};
constexpr QueueGroup kRemoteFiles{kBlocks.End(), 1, "REMOTE_FILE"};
constexpr QueueGroup kManagedBuffers{kRemoteFiles.End(), 6, "MANAGED_BUFFER"};
constexpr QueueGroup kTinyBuffers{kManagedBuffers.End(), 1, "TINY_BUFFER"};
constexpr std::array kQueueGroups{kBlocks, kRemoteFiles, kManagedBuffers,
                                  kTinyBuffers};

const QueueGroup& QueueGroupFor(const BlockMemory& memory) {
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

}  // namespace

//! A clock over the loaded blocks of one type and priority. Pins and unpins
//! never touch it: a block joins it once it is loaded and leaves it once it is
//! unloaded or destroyed. Eviction moves the hand past pinned blocks and gives
//! used blocks one more round. Blocks join the stripe of the CPU they are
//! loaded on, so threads that allocate and free blocks at once take different
//! locks; eviction goes around the stripes in turn.
struct EvictionQueue {
 public:
  explicit EvictionQueue(bool counts_bytes_p) : counts_bytes(counts_bytes_p) {}

  void Add(BlockMemory& memory) {
    const auto index = TaskScheduler::GetEstimatedCPUId() % STRIPES;
    auto& stripe = stripes[index];
    absl::MutexLock guard(stripe.lock);
    idx_t slot;
    if (stripe.free_slots.empty()) {
      slot = stripe.slots.size();
      stripe.slots.emplace_back(&memory, &memory.GetBudget());
    } else {
      slot = stripe.free_slots.back();
      stripe.free_slots.pop_back();
      stripe.slots[slot] = {&memory, &memory.GetBudget()};
    }
    memory.queue = this;
    memory.queue_stripe = index;
    memory.queue_slot = slot;
    stripe.blocks.store(stripe.blocks.load(std::memory_order_relaxed) + 1,
                        std::memory_order_relaxed);
    stripe.insertions.store(
      stripe.insertions.load(std::memory_order_relaxed) + 1,
      std::memory_order_relaxed);
    if (counts_bytes) {
      memory.queue_bytes = memory.GetMemoryUsage();
      bytes.fetch_add(memory.queue_bytes, std::memory_order_relaxed);
    }
  }

  void Remove(BlockMemory& memory) {
    auto& stripe = stripes[memory.queue_stripe];
    absl::MutexLock guard(stripe.lock);
    D_ASSERT(stripe.slots[memory.queue_slot].memory == &memory);
    stripe.slots[memory.queue_slot] = {};
    stripe.free_slots.push_back(memory.queue_slot);
    memory.queue = nullptr;
    stripe.blocks.store(stripe.blocks.load(std::memory_order_relaxed) - 1,
                        std::memory_order_relaxed);
    if (counts_bytes) {
      bytes.fetch_sub(memory.queue_bytes, std::memory_order_relaxed);
    }
  }

  //! The next block to evict, or nothing once the budget is spent: each block
  //! and each stripe passed costs one. A budget of INVALID_INDEX starts at
  //! three rounds of the clock: the first clears the marks of used blocks, the
  //! second evicts them, and the third takes unpinned blocks marked again
  //! since, so pins that keep marking blocks cannot leave the eviction without
  //! a victim while unpinned blocks are loaded.
  std::shared_ptr<BlockMemory> NextVictim(idx_t& budget,
                                          const SharedBudget* owner,
                                          std::atomic<idx_t>& owner_stripe) {
    auto& next = owner ? owner_stripe : next_stripe;
    const idx_t round = GetApproximateSize() + STRIPES;
    if (budget == DConstants::INVALID_INDEX) {
      budget = 3 * round;
    }
    while (budget > 0) {
      auto& stripe = stripes[next.load(std::memory_order_relaxed) % STRIPES];
      {
        absl::MutexLock guard(stripe.lock);
        // Go around this stripe once, then on to the next.
        for (idx_t passed = 0; passed < stripe.slots.size() && budget > 0;
             passed++) {
          stripe.hand =
            stripe.hand + 1 < stripe.slots.size() ? stripe.hand + 1 : 0;
          const auto [memory, account] = stripe.slots[stripe.hand];
          if (!memory) {
            continue;
          }
          budget--;
          if ((owner ? account != owner || memory->GetReaders()
                     : !memory->IsUnpinnedAndLoaded()) ||
              (budget >= round && memory->TakeReferenced())) {
            continue;
          }
          // A block being destroyed waits for the lock to leave the queue, and
          // cannot be locked anymore.
          auto victim = memory->weak_from_this().lock();
          if (victim) {
            next.fetch_add(1, std::memory_order_relaxed);
            return victim;
          }
        }
      }
      budget -= budget > 0;
      next.fetch_add(1, std::memory_order_relaxed);
    }
    return nullptr;
  }

  idx_t GetApproximateSize() const {
    idx_t result = 0;
    for (auto& stripe : stripes) {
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
    for (auto& stripe : stripes) {
      result += stripe.insertions.load(std::memory_order_relaxed);
    }
    return result;
  }

 private:
  static constexpr idx_t STRIPES = 64;
  struct Slot {
    BlockMemory* memory = nullptr;
    const SharedBudget* account = nullptr;
  };
  struct ABSL_CACHELINE_ALIGNED Stripe {
    absl::Mutex lock;
    //! The blocks in the stripe, and the slots of blocks that left it
    std::vector<Slot> slots ABSL_GUARDED_BY(lock);
    std::vector<idx_t> free_slots ABSL_GUARDED_BY(lock);
    //! The clock hand
    idx_t hand ABSL_GUARDED_BY(lock) = 0;
    //! Written under the lock, read without it
    std::atomic<idx_t> blocks{0};
    std::atomic<idx_t> insertions{0};
  };
  std::array<Stripe, STRIPES> stripes;
  //! The stripe eviction looks at
  std::atomic<idx_t> next_stripe{0};
  const bool counts_bytes;
  std::atomic<idx_t> bytes{0};
};

BufferPool& BufferPool::Get() {
  static absl::NoDestructor<BufferPool> pool;
  return *pool;
}

Allocator& BufferAllocator::Get(const MemoryTag tag) {
  return BufferPool::Get().GetBufferAllocator(tag);
}

template<size_t... Tags>
static std::array<Allocator, sizeof...(Tags)> AllocatorPerTag(
  SharedBudget& budget, std::index_sequence<Tags...>) {
  return {Allocator{&budget, static_cast<MemoryTag>(Tags)}...};
}

BufferPool::BufferPool()
  : root(RuntimeConfig::DefaultMaxMemory()),
    server(root, SharedBudget::kUnlimited),
    buffer_allocators(
      AllocatorPerTag(root, std::make_index_sequence<MEMORY_TAG_COUNT>())),
    server_allocator(&server),
    allocator_bulk_deallocation_flush_threshold(
      RuntimeOptions::kBulkDeallocationFlushThreshold),
    external_file_cache_min_memory(DConstants::INVALID_INDEX),
    temporary_memory_manager(std::make_unique<TemporaryMemoryManager>(root)),
    block_allocator(BlockAllocator::Get()) {
  queues.reserve(kQueueGroups.back().End());
  for (const auto& group : kQueueGroups) {
    SDB_ASSERT(group.first == queues.size());
    for (idx_t i = group.first; i < group.End(); ++i) {
      queues.push_back(
        std::make_unique<EvictionQueue>(i == kRemoteFiles.first));
    }
  }
}

void BufferPool::Open(RuntimeConfig& config) {
  auto& options = config.options;
  block_allocator.ValidateSize(options.block_allocator_size);
  if (options.maximum_memory == DConstants::INVALID_INDEX) {
    options.maximum_memory = RuntimeConfig::DefaultMaxMemory();
  }
  SetLimit(options.maximum_memory, "");
  SetAllocatorBulkDeallocationFlushThreshold(
    options.allocator_bulk_deallocation_flush_threshold);
  SetExternalFileCacheMinMemory(options.external_file_cache_min_memory);
  block_allocator.Resize(options.block_allocator_size, true);
}

void BufferPool::Close() {
  block_allocator.FlushAll();
  Heap::SetBackgroundThreads(false);
}

void BufferPool::AddBlock(BlockMemory& memory) {
  if (memory.GetBufferType() == FileBufferType::TINY_BUFFER || memory.queue) {
    return;
  }
  GetEvictionQueueForBlockMemory(memory).Add(memory);
}

void BufferPool::RemoveBlock(BlockMemory& memory) {
  if (memory.queue) {
    memory.queue->Remove(memory);
  }
}

void BufferPool::CountEviction(const BlockMemory& memory) {
  evictions_per_tag[uint8_t(memory.GetMemoryTag())].fetch_add(
    1, std::memory_order_relaxed);
}

void BufferPool::ThrowEvictedDataUnderflow(idx_t size, idx_t evicted) {
  throw InternalException(
    "Released %llu evicted bytes, but only %llu were evicted", size, evicted);
}

idx_t BufferPool::GetEvictions(MemoryTag tag) const {
  return evictions_per_tag[uint8_t(tag)].load(std::memory_order_relaxed);
}

EvictionQueue& BufferPool::GetEvictionQueueForBlockMemory(
  const BlockMemory& memory) {
  const auto& group = QueueGroupFor(memory);
  const auto priority = memory.GetEvictionQueueIndex();
  const auto index =
    priority < group.count ? group.End() - priority - 1 : group.first;
  return *queues[index];
}

SharedBudget::Failure BufferPool::TryCharge(SharedBudget& account,
                                            MemoryTag tag,
                                            idx_t bytes) noexcept {
  const auto slot = SharedCounter::SlotIndex();
  if (const auto failure = account.TryCharge(bytes, slot)) {
    return failure;
  }
  tag_usage[slot].bytes[static_cast<uint8_t>(tag)].fetch_add(
    bytes, std::memory_order_relaxed);
  return {};
}

void BufferPool::Charge(SharedBudget& account, MemoryTag tag, idx_t bytes) {
  if (&account == &server) {
    Overdraw(account, tag, bytes);
    return;
  }
  if (const auto failure = TryCharge(account, tag, bytes)) [[unlikely]] {
    ReclaimOrThrow(failure, account, tag, bytes);
  }
}

void BufferPool::ReclaimOrThrow(SharedBudget::Failure failure,
                                SharedBudget& account, MemoryTag tag,
                                idx_t bytes) {
  if (bytes <= failure.full->Limit() && bytes <= root.Limit()) {
    failure = Reclaim([&] { return TryCharge(account, tag, bytes); });
  }
  if (failure && !TryCross(failure, account, tag, bytes)) {
    throw OutOfMemoryException("failed to allocate data of size %s (%s)",
                               StringUtil::BytesToHumanReadableString(bytes),
                               failure.full->Usage());
  }
}

void BufferPool::Overdraw(SharedBudget& account, MemoryTag tag,
                          idx_t bytes) noexcept {
  const auto slot = SharedCounter::SlotIndex();
  account.Overdraw(bytes, slot);
  tag_usage[slot].bytes[static_cast<uint8_t>(tag)].fetch_add(
    bytes, std::memory_order_relaxed);
}

bool BufferPool::TryCross(SharedBudget::Failure failure, SharedBudget& account,
                          MemoryTag tag, idx_t bytes) {
  if (failure.full != &root) {
    return false;
  }
  const auto held = ReleasableMemory::AskFor(failure.missing);
  if (held < failure.missing ||
      (&account != &root && account.Used() + bytes > held)) {
    return false;
  }
  Overdraw(account, tag, bytes);
  return true;
}

bool BufferPool::MakeRoom() {
  if (root.Estimate() <= root.Limit()) {
    return true;
  }
  return !Reclaim([&] { return root.TryCharge(0); });
}

void BufferPool::Free(SharedBudget& account, MemoryTag tag,
                      idx_t bytes) noexcept {
  const auto slot = SharedCounter::SlotIndex();
  account.Free(bytes, slot);
  tag_usage[slot].bytes[static_cast<uint8_t>(tag)].fetch_sub(
    bytes, std::memory_order_relaxed);
}

idx_t BufferPool::GetTagMemory(MemoryTag tag) const noexcept {
  idx_t total = 0;
  for (const auto& slot : tag_usage) {
    total +=
      slot.bytes[static_cast<uint8_t>(tag)].load(std::memory_order_relaxed);
  }
  return static_cast<int64_t>(total) < 0 ? 0 : total;
}

SharedBudget::Failure BufferPool::Reclaim(
  TryChargeFunction charge, const GlobalObjectCache::Handle& requester) {
  return EvictUntil(charge, [&](auto failure, EvictionGenerations seen) {
    FlushOnBulkDeallocation();
    try {
      return EvictAny(QueryContext(), failure, seen, requester);
    } catch (const IOException& e) {
      throw OutOfMemoryException(
        "failed to free %s of memory: %s",
        StringUtil::BytesToHumanReadableString(failure.missing),
        ErrorData(e).RawMessage());
    }
  });
}

SharedBudget::Failure BufferPool::EvictUntil(
  TryChargeFunction charge,
  absl::FunctionRef<bool(SharedBudget::Failure failure,
                         EvictionGenerations seen)>
    evict) {
  while (true) {
    const EvictionGenerations seen{block_progress.Generation(),
                                   cache_progress.Generation()};
    const auto failure = charge();
    if (!failure) {
      return failure;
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

idx_t BufferPool::GetMaxMemory() const { return root.Limit(); }

idx_t BufferPool::GetOperatorMemoryLimit() const { return GetMaxMemory(); }

TemporaryMemoryManager& BufferPool::GetTemporaryMemoryManager() {
  return *temporary_memory_manager;
}

std::expected<BufferPoolReservation, SharedBudget::Failure>
BufferPool::EvictBlocks(QueryContext context, SharedBudget& budget,
                        MemoryTag tag, idx_t extra_memory,
                        std::unique_ptr<FileBuffer>* buffer) {
  FlushOnBulkDeallocation();
  const auto& smallest = budget.Limit() < root.Limit() ? budget : root;
  if (extra_memory > smallest.Limit()) {
    return std::unexpected{SharedBudget::Failure{&smallest, extra_memory}};
  }
  BufferPoolReservation reservation{&budget, tag};
  const auto charge = [&] { return reservation.TryResize(extra_memory); };
  const auto evict = [&](SharedBudget::Failure failure,
                         EvictionGenerations seen) {
    return EvictAny(context, failure, seen, irs::Runtime::Get().Objects(),
                    extra_memory, buffer && !*buffer ? buffer : nullptr);
  };
  if (const auto failure = EvictUntil(charge, evict)) {
    return std::unexpected{failure};
  }
  FlushAfterAllocation(extra_memory);
  return reservation;
}

void BufferPool::FlushAfterAllocation(idx_t bytes) {
  if (bytes > allocator_bulk_deallocation_flush_threshold) {
    FlushAllocator(bytes);
  }
}

BufferPool::EvictionProgress::Scope::~Scope() {
  progress.state.fetch_add((reclaimed ? kGeneration : 0) - 1,
                           std::memory_order_release);
  progress.state.notify_all();
}

uint64_t BufferPool::EvictionProgress::Generation() const {
  return state.load(std::memory_order_acquire) / kGeneration;
}

bool BufferPool::EvictionProgress::Await(uint64_t generation) const {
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

bool BufferPool::EvictAny(QueryContext context, SharedBudget::Failure failure,
                          EvictionGenerations seen,
                          const GlobalObjectCache::Handle& requester,
                          idx_t reuse_size,
                          std::unique_ptr<FileBuffer>* buffer) {
  EvictionRequest request{context, reuse_size, buffer, {}};
  if (TryEvict(request, failure, seen, requester)) {
    return true;
  }
  if (request.spill_error) {
    std::rethrow_exception(request.spill_error);
  }
  return false;
}

bool BufferPool::TryEvict(EvictionRequest& request,
                          const SharedBudget::Failure failure,
                          const EvictionGenerations seen,
                          const GlobalObjectCache::Handle& requester) {
  const auto bytes = failure.missing;
  request.owner = failure.full == &root ? nullptr : failure.full;
  request.busy = false;
  if (EvictQueues(request, bytes) ||
      ((!request.owner || request.busy) && block_progress.Await(seen.blocks))) {
    return true;
  }
  return !request.owner &&
         (GlobalObjectCache::Get().EvictToReduceMemory(bytes, requester) ||
          cache_progress.Await(seen.cache));
}

idx_t BufferPool::MissingFor(const QueryContext context, const idx_t bytes) {
  static constexpr idx_t UNCOUNTED =
    SharedCounter::kSlots * SharedCounter::kBatch;
  static constexpr idx_t BYTES_AT_ONCE = idx_t(1) << 22;
  const auto client = context.GetClientContext();
  const std::array<const SharedBudget*, 2> budgets{
    client ? &client->memory->budget : &root, &root};
  if (absl::c_all_of(budgets, [&](const SharedBudget* budget) {
        return budget->Estimate() + UNCOUNTED + bytes <= budget->Limit();
      })) {
    return 0;
  }
  const auto fits = [&]() -> SharedBudget::Failure {
    for (const auto* budget : budgets) {
      const auto wanted = budget->Used() + bytes;
      const auto limit = budget->Limit();
      if (wanted > limit) {
        return {budget, wanted - limit};
      }
    }
    return {};
  };
  EvictionRequest request{context, 0, nullptr, {}};
  const auto failure = EvictUntil(
    fits, [&](SharedBudget::Failure step, const EvictionGenerations seen) {
      step.missing = std::min(step.missing, BYTES_AT_ONCE);
      return TryEvict(request, step, seen, {});
    });
  return failure.missing;
}

idx_t BufferPool::EvictQueues(EvictionRequest& request, idx_t bytes) {
  auto& remote_files = *queues[kRemoteFiles.first];
  const auto remote_floor = request.owner ? 0 : GetExternalFileCacheMinMemory();
  const std::span all{queues};
  idx_t freed = 0;
  for (auto& queue :
       request.owner ? all.subspan(kManagedBuffers.first, kManagedBuffers.count)
                     : all) {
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

idx_t BufferPool::EvictQueue(EvictionRequest& request, EvictionQueue& queue,
                             idx_t bytes, idx_t keep) {
  idx_t freed = 0;
  idx_t budget = DConstants::INVALID_INDEX;
  std::atomic<idx_t> owner_stripe{TaskScheduler::GetEstimatedCPUId()};
  while (freed < bytes && (keep == 0 || queue.GetBytes() > keep)) {
    auto victim = queue.NextVictim(budget, request.owner, owner_stripe);
    if (!victim) {
      break;
    }
    EvictionProgress::Scope scope(block_progress);
    auto lock = victim->TryGetLock();
    if (!lock || !victim->CanUnload()) {
      request.busy |= !lock;
      continue;
    }
    const auto size = victim->GetMemoryUsage();
    std::unique_ptr<FileBuffer> unloaded;
    try {
      unloaded = victim->UnloadAndTakeBlock(lock, request.context);
    } catch (const OutOfMemoryException&) {
      if (!request.spill_error) {
        request.spill_error = std::current_exception();
      }
      continue;
    }
    if (!unloaded) {
      continue;
    }
    scope.reclaimed = true;
    CountEviction(*victim);
    freed += size;
    if (request.buffer && unloaded->OwnsInternalBuffer() &&
        unloaded->AllocSize() == request.reuse_size) {
      *request.buffer = std::move(unloaded);
      break;
    }
  }
  return freed;
}

void BufferPool::SetLimit(idx_t limit, const char* exception_postscript) {
  {
    absl::MutexLock guard(limit_lock);
    ChangeLimit(limit, exception_postscript);
  }
  block_allocator.FlushAll();
}

void BufferPool::ChangeLimit(idx_t limit, const char* exception_postscript) {
  const auto charge = [&]() -> SharedBudget::Failure {
    const auto missing = root.TrySetLimit(limit);
    return {missing ? &root : nullptr, missing};
  };
  if (const auto failure = Reclaim(charge)) {
    if (ReleasableMemory::AskFor(failure.missing) < failure.missing) {
      throw OutOfMemoryException(
        "Failed to change memory limit to %lld: could not free up enough "
        "memory for the new limit%s",
        limit, exception_postscript);
    }
    root.SetLimit(limit);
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
  const auto size =
    external_file_cache_min_memory.load(std::memory_order_relaxed);
  if (size == DConstants::INVALID_INDEX) {
    return GetMaxMemory() / EXTERNAL_FILE_CACHE_MIN_MEMORY_DIVISOR;
  }
  return size;
}

idx_t BufferPool::GetBulkDeallocationFlushThreshold() const {
  // freed memory that the allocator still holds must stay a small fraction of
  // the memory limit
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
  // freed memory that the allocator still holds only matters once it could push
  // us past the memory limit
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
  for (const auto& group : kQueueGroups) {
    for (idx_t i = group.first; i < group.End(); ++i) {
      const auto& queue = *queues[i];
      result.emplace_back(i, group.name, queue.GetApproximateSize(),
                          queue.GetTotalInsertions());
    }
  }
  return result;
}

}  // namespace duckdb
