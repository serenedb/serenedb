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

#include "iresearch/io/buffer/block_allocator.hpp"

#include <absl/base/no_destructor.h>

#include <bit>
#include <cstdlib>
#include <functional>
#include <span>
#include <vector>

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/parallel/concurrentqueue.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/heap.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

#if defined(_WIN32)
#include "iresearch/utils/system/windows.hpp"
#else
#include <sys/mman.h>
#endif

namespace duckdb {

static void SortBlocks(std::vector<uint32_t>& blocks) {
  irs::ordering::UnstableSort(std::span{blocks}, std::less<>{});
}

//===--------------------------------------------------------------------===//
// Memory Helpers
//===--------------------------------------------------------------------===//
static data_ptr_t AllocateVirtualMemory(const idx_t size) {
#if INTPTR_MAX == INT32_MAX
  // Disable on 32-bit
  return nullptr;
#endif

#if defined(_WIN32)
  // This returns nullptr on failure
  return data_ptr_t(VirtualAlloc(nullptr, size, MEM_RESERVE, PAGE_NOACCESS));
#else
  const auto ptr = mmap(nullptr, size, PROT_READ | PROT_WRITE,
                        MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  return ptr == MAP_FAILED ? nullptr : data_ptr_cast(ptr);
#endif
}

static void OnFirstAllocation(const data_ptr_t pointer, const idx_t size) {
  bool success = true;
#if defined(_WIN32)
  success = VirtualAlloc(pointer, size, MEM_COMMIT, PAGE_READWRITE);
#elif defined(__APPLE__)
  // Nothing to do here
#else
  // Pre-fault the memory
  for (idx_t i = 0; i < size; i += 4096) {
    pointer[i] = 0;
  }
#endif
  if (!success) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("OnFirstAllocation failed"));
  }
}

static void OnDeallocation(const data_ptr_t pointer, const idx_t size) {
  bool success;
#if defined(_WIN32)
  success = VirtualFree(pointer, size, MEM_DECOMMIT);
#elif defined(__APPLE__)
  success = madvise(pointer, size, MADV_FREE_REUSABLE) == 0;
#else
  success = madvise(pointer, size, MADV_DONTNEED) == 0;
#endif
  if (!success) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("OnDeallocation failed"));
  }
}

//===--------------------------------------------------------------------===//
// BlockAllocatorThreadLocalState
//===--------------------------------------------------------------------===//
struct BlockQueue {
  duckdb_moodycamel::ConcurrentQueue<uint32_t> q;
};

class BlockAllocatorThreadLocalState {
 public:
  explicit BlockAllocatorThreadLocalState(
    const BlockAllocator& block_allocator_p)
    : block_allocator(block_allocator_p) {
    untouched.reserve(BATCH_SIZE);
    touched.reserve(FREE_THRESHOLD);
  }
  ~BlockAllocatorThreadLocalState() { Clear(); }

 public:
  data_ptr_t Allocate() {
    auto pointer = TryAllocateFromLocal();
    if (pointer) {
      return pointer;
    }

    // We have run out of local blocks
    if (TryGetBatch(touched, *block_allocator.touched) ||
        TryGetBatch(untouched, *block_allocator.untouched)) {
      // We have refilled local blocks
      pointer = TryAllocateFromLocal();
      D_ASSERT(pointer);
      return pointer;
    }

    // We have also run out of global blocks, use malloc
    return BlockAllocator::AllocateUnpooled(block_allocator.block_size);
  }

  void Free(const data_ptr_t pointer) {
    touched.push_back(block_allocator.GetBlockID(pointer));
    if (touched.size() < FREE_THRESHOLD) {
      return;
    }

    // Upon reaching the threshold, we return a local batch to global
    SortBlocks(touched);
    block_allocator.touched->q.enqueue_bulk(touched.end() - BATCH_SIZE,
                                            BATCH_SIZE);
    touched.resize(touched.size() - BATCH_SIZE);
  }

  void Clear() {
    if (!touched.empty()) {
      block_allocator.touched->q.enqueue_bulk(touched.begin(), touched.size());
    }
    if (!untouched.empty()) {
      block_allocator.untouched->q.enqueue_bulk(untouched.begin(),
                                                untouched.size());
    }
    touched.clear();
    untouched.clear();
  }

 private:
  data_ptr_t TryAllocateFromLocal() {
    if (!touched.empty()) {
      const auto pointer = block_allocator.GetPointer(touched.back());
      touched.pop_back();
      return pointer;
    }
    if (!untouched.empty()) {
      const auto pointer = block_allocator.GetPointer(untouched.back());
      untouched.pop_back();
      OnFirstAllocation(pointer, block_allocator.block_size);
      return pointer;
    }
    return nullptr;
  }

  static bool TryGetBatch(std::vector<uint32_t>& local, BlockQueue& global) {
    D_ASSERT(local.empty());
    local.resize(BATCH_SIZE);
    const auto size = global.q.try_dequeue_bulk(local.begin(), BATCH_SIZE);
    local.resize(size);
    SortBlocks(local);
    return !local.empty();
  }

 private:
  const BlockAllocator& block_allocator;

  static constexpr idx_t BATCH_SIZE = 128;
  static constexpr idx_t FREE_THRESHOLD = BATCH_SIZE * 2;

  std::vector<uint32_t> untouched;
  std::vector<uint32_t> touched;
};

static BlockAllocatorThreadLocalState& GetBlockAllocatorThreadLocalState(
  const BlockAllocator& block_allocator) {
  thread_local BlockAllocatorThreadLocalState local_state(block_allocator);
  return local_state;
}

//===--------------------------------------------------------------------===//
// BlockAllocator
//===--------------------------------------------------------------------===//
BlockAllocator::BlockAllocator(const idx_t block_size_p,
                               const idx_t virtual_memory_size_p)
  : block_size(block_size_p),
    block_size_div_shift(std::countr_zero(block_size)),
    virtual_memory_size(AlignValue(virtual_memory_size_p, block_size)),
    virtual_memory_space(nullptr),
    physical_memory_size(0),
    untouched(std::make_unique<BlockQueue>()),
    touched(std::make_unique<BlockQueue>()) {
  D_ASSERT(std::has_single_bit(block_size));
}

BlockAllocator& BlockAllocator::Get() {
  static absl::NoDestructor<BlockAllocator> allocator(
    DEFAULT_BLOCK_ALLOC_SIZE,
    RuntimeConfig::GetSystemAvailableMemory() * 8 / 10);
  return *allocator;
}

static data_ptr_t CheckAllocation(void* pointer, const idx_t size) {
  if (!pointer) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OUT_OF_MEMORY),
      ERR_MSG("Failed to allocate block of ", size, " bytes (bad allocation)",
              irs::pg::kOutOfMemoryAdvice));
  }
  return data_ptr_cast(pointer);
}

static void CheckUnpooledAllocation(const idx_t size) {
  Allocator::CheckAllocationSize(size);
  SDB_IF_FAILURE("unpooled_allocation_failure") {
    CheckAllocation(nullptr, size);
  }
}

data_ptr_t BlockAllocator::AllocateUnpooled(const idx_t size) {
  CheckUnpooledAllocation(size);
  return CheckAllocation(std::malloc(size), size);
}

data_ptr_t BlockAllocator::ReallocateUnpooled(const data_ptr_t pointer,
                                              const idx_t new_size) {
  CheckUnpooledAllocation(new_size);
  return CheckAllocation(std::realloc(pointer, new_size), new_size);
}

void BlockAllocator::ValidateSize(idx_t bytes) const {
  if (bytes > virtual_memory_size ||
      DivBlockSize(bytes) > std::numeric_limits<uint32_t>::max()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The \"block_allocator_size\" setting cannot be greater than the "
              "virtual memory size (virtual memory size: ",
              virtual_memory_size, ")"));
  }
}

void BlockAllocator::Resize(idx_t bytes) {
  ValidateSize(bytes);
  Resize(bytes, false);
}

void BlockAllocator::Resize(const idx_t new_physical_memory_size,
                            bool grow_only) {
  absl::MutexLock guard(physical_memory_lock);
  if (grow_only && new_physical_memory_size <= physical_memory_size) {
    return;
  }

  if (new_physical_memory_size != 0 && !IsActive()) {
    virtual_memory_space = AllocateVirtualMemory(virtual_memory_size);
    if (!IsActive()) {
      return;  // Failed to initialize
    }
  }

  if (new_physical_memory_size < physical_memory_size) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "The \"block_allocator_size\" setting cannot be reduced (current: ",
        physical_memory_size.load(), ")"));
  }

  // Enqueue block IDs efficiently in batches
  uint32_t block_ids[STANDARD_VECTOR_SIZE];
  const auto start = NumericCast<uint32_t>(DivBlockSize(physical_memory_size));
  const auto end =
    NumericCast<uint32_t>(DivBlockSize(new_physical_memory_size));
  for (idx_t block_id = start; block_id < end;
       block_id += STANDARD_VECTOR_SIZE) {
    const auto next = std::min<idx_t>(end - block_id, STANDARD_VECTOR_SIZE);
    for (uint32_t i = 0; i < next; i++) {
      block_ids[i] = static_cast<uint32_t>(block_id + i);
    }
    untouched->q.enqueue_bulk(block_ids, next);
  }

  // Finally, update to the new size
  physical_memory_size = new_physical_memory_size;
}

idx_t BlockAllocator::GetPhysicalMemorySize() const {
  return physical_memory_size.load(std::memory_order_relaxed);
}

bool BlockAllocator::IsActive() const {
  return virtual_memory_space.load(std::memory_order_relaxed);
}

bool BlockAllocator::IsEnabled() const {
  return physical_memory_size.load(std::memory_order_relaxed) != 0;
}

bool BlockAllocator::IsInPool(const data_ptr_t pointer) const {
  const auto base = reinterpret_cast<uintptr_t>(
    virtual_memory_space.load(std::memory_order_relaxed));
  return base &&
         reinterpret_cast<uintptr_t>(pointer) - base < virtual_memory_size;
}

idx_t BlockAllocator::ModuloBlockSize(const idx_t n) const {
  return n & (block_size - 1);
}

idx_t BlockAllocator::DivBlockSize(const idx_t n) const {
  return n >> block_size_div_shift;
}

uint32_t BlockAllocator::GetBlockID(const data_ptr_t pointer) const {
  D_ASSERT(IsInPool(pointer));
  const auto offset = NumericCast<idx_t>(
    pointer - virtual_memory_space.load(std::memory_order_relaxed));
  D_ASSERT(ModuloBlockSize(offset) == 0);
  const auto block_id = NumericCast<uint32_t>(DivBlockSize(offset));
  VerifyBlockID(block_id);
  return block_id;
}

void BlockAllocator::VerifyBlockID(const uint32_t block_id) const {
  D_ASSERT(block_id < NumericCast<uint32_t>(virtual_memory_size / block_size));
}

data_ptr_t BlockAllocator::GetPointer(const uint32_t block_id) const {
  VerifyBlockID(block_id);
  return virtual_memory_space.load(std::memory_order_relaxed) +
         NumericCast<idx_t>(block_id) * block_size;
}

data_ptr_t BlockAllocator::AllocateData(const idx_t size) const {
  if (!IsActive() || !IsEnabled() || size != block_size) {
    return AllocateUnpooled(size);
  }
  return GetBlockAllocatorThreadLocalState(*this).Allocate();
}

void BlockAllocator::FreeData(const data_ptr_t pointer,
                              const idx_t size) const {
  AddDeallocated(size);
  if (!IsInPool(pointer)) {
    return FreeUnpooled(pointer);
  }
  D_ASSERT(size == block_size);
  GetBlockAllocatorThreadLocalState(*this).Free(pointer);
}

data_ptr_t BlockAllocator::ReallocateData(const data_ptr_t pointer,
                                          const idx_t old_size,
                                          const idx_t new_size) const {
  if (old_size == new_size) {
    return pointer;
  }

  // If both the old and new allocation are not (or cannot be) in the pool,
  // immediately use the fallback allocator
  if (!IsActive() || (!IsInPool(pointer) && new_size != block_size)) {
    return ReallocateUnpooled(pointer, new_size);
  }

  // Either old or new can be in the pool: allocate, copy, and free
  const auto new_pointer = AllocateData(new_size);
  memcpy(new_pointer, pointer, std::min(old_size, new_size));
  FreeData(pointer, old_size);
  return new_pointer;
}

bool BlockAllocator::SupportsFlush() const {
  return (IsActive() && IsEnabled()) || Heap::SupportsFlush();
}

void BlockAllocator::ThreadFlush(bool allocator_background_threads,
                                 idx_t threshold, idx_t thread_count) const {
  if (IsActive() && IsEnabled()) {
    GetBlockAllocatorThreadLocalState(*this).Clear();
  }
  if (Heap::SupportsFlush()) {
    Heap::ThreadFlush(allocator_background_threads, threshold, thread_count);
  }
}

void BlockAllocator::FlushAll(const optional_idx extra_memory) const {
  deallocated_since_flush.total.store(0, std::memory_order_relaxed);
  if (IsActive() && IsEnabled() && extra_memory.IsValid()) {
    FreeInternal(extra_memory.GetIndex());
  }
  if (Heap::SupportsFlush()) {
    Heap::FlushAll();
  }
}

idx_t BlockAllocator::GetDeallocatedSinceFlush() const {
  return deallocated_since_flush.Get(false);
}

idx_t BlockAllocator::ClaimDeallocated(const idx_t threshold) const {
  if (!SupportsFlush()) {
    return 0;
  }
  const idx_t claimed =
    deallocated_since_flush.total.exchange(0, std::memory_order_relaxed);
  if (claimed < threshold) {
    AddDeallocated(claimed);
    return 0;
  }
  return claimed;
}

void BlockAllocator::AddDeallocated(const idx_t size) const {
  deallocated_since_flush.Add(size, SharedCounter::SlotIndex());
}

void BlockAllocator::FreeInternal(const idx_t extra_memory) const {
  auto count = DivBlockSize(std::min(extra_memory, GetPhysicalMemorySize()));
  std::vector<uint32_t> to_free_buffer;
  to_free_buffer.resize(count);
  count = touched->q.try_dequeue_bulk(to_free_buffer.begin(), count);
  if (count == 0) {
    return;
  }
  to_free_buffer.resize(count);

  // Sort so we can coalesce madvise calls
  SortBlocks(to_free_buffer);

  // Coalesce and free
  uint32_t block_id_start = to_free_buffer[0];
  for (idx_t i = 1; i < to_free_buffer.size(); i++) {
    const auto& previous_block_id = to_free_buffer[i - 1];
    const auto& current_block_id = to_free_buffer[i];
    if (previous_block_id == current_block_id - 1) {
      continue;  // Current is contiguous with previous block
    }

    // Previous block is the last contiguous block starting from block_id_start,
    // free them in one go
    FreeContiguousBlocks(block_id_start, previous_block_id);

    // Continue coalescing from the current
    block_id_start = current_block_id;
  }

  // Don't forget the last one
  FreeContiguousBlocks(block_id_start, to_free_buffer.back());

  // Make freed blocks available to allocate again
  untouched->q.enqueue_bulk(to_free_buffer.begin(), to_free_buffer.size());
}

void BlockAllocator::FreeContiguousBlocks(
  const uint32_t block_id_start, const uint32_t block_id_end_including) const {
  const auto pointer = GetPointer(block_id_start);
  const auto num_blocks = block_id_end_including - block_id_start + 1;
  const auto size = num_blocks * block_size;
  OnDeallocation(pointer, size);
}

}  // namespace duckdb
