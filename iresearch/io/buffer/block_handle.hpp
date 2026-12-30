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

#include <absl/base/optimization.h>
#include <absl/synchronization/mutex.h>

#include <mutex>

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/destroy_buffer_upon.hpp"
#include "iresearch/io/buffer/file_buffer.hpp"
#include "iresearch/io/buffer/memory_tag.hpp"
#include "iresearch/io/buffer/pool_reservation.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

// Forward declaration.
class BlockManager;
class BufferHandle;
class BufferManager;
class BlockHandle;
class InterruptListeners;
struct EvictionQueue;

using BlockLock = std::unique_lock<absl::Mutex>;

//! The name of the bytes a block holds, the same in every process that reads
//! them: a copy of an evicted block that has a name outlives the block, and a
//! later block with the same name reads it instead of fetching the bytes again
struct BlockCopyName {
  static constexpr uint64_t OF_RUN = uint64_t(1) << 63;

  uint64_t high = 0;
  uint64_t low = 0;

  bool OfRun() const { return (high & OF_RUN) != 0; }

  //! Whether the block has a name; a block without one keeps its copy only
  //! while it lives
  bool IsSet() const { return high != 0 || low != 0; }
  bool operator==(const BlockCopyName& other) const = default;
  //! 32 hex digits
  std::string ToString() const;
  //! Parses what ToString returns, and nothing else
  static bool TryParse(const std::string& text, BlockCopyName& result);
};

struct BlockCopyNameHash {
  size_t operator()(const BlockCopyName& name) const { return name.low; }
};

class ABSL_CACHELINE_ALIGNED BlockMemory
  : public std::enable_shared_from_this<BlockMemory> {
  friend class BufferPool;
  friend struct EvictionQueue;

 public:
  BlockMemory(BufferManager& buffer_manager, block_id_t block_id_p,
              MemoryTag tag_p, idx_t block_alloc_size_p)
    : BlockMemory(buffer_manager, block_id_p, tag_p, block_alloc_size_p,
                  FileBufferType::BLOCK, DestroyBufferUpon::EVICTION) {}
  BlockMemory(BufferManager& buffer_manager, block_id_t block_id_p,
              MemoryTag tag_p, idx_t block_alloc_size,
              FileBufferType buffer_type_p,
              DestroyBufferUpon destroy_buffer_upon_p);
  BlockMemory(BufferManager& buffer_manager, block_id_t block_id_p,
              MemoryTag tag_p, std::unique_ptr<FileBuffer> buffer_p,
              DestroyBufferUpon destroy_buffer_upon_p, idx_t size_p,
              BufferPoolReservation&& reservation);
  ~BlockMemory();

 public:
  //! Returns a const reference to the buffer manager.
  const BufferManager& GetBufferManager() const { return buffer_manager; }
  //! Returns a reference to the buffer manager.
  BufferManager& GetBufferManager() { return buffer_manager; }
  //! Returns the block ID.
  block_id_t BlockId() const { return block_id; }
  //! Locks the memory block.
  BlockLock GetLock() { return BlockLock(lock); }
  BlockLock TryGetLock() { return BlockLock(lock, std::try_to_lock); }
  //! Verification-only: ensure that the lock matches this memory's lock.
  void VerifyMutex(BlockLock& l) const {
    D_ASSERT(l.owns_lock());
    D_ASSERT(l.mutex() == &lock);
  }
  //! Returns the block state.
  BlockState GetState() const { return state; }
  //! Sets the block state.
  void SetState(BlockState state_p) {
    state = state_p;
    if (state_p == BlockState::BLOCK_LOADED) {
      loaded_buffer = buffer.get();
      loaded_data = buffer ? buffer->GetDataMutable() : nullptr;
      readers.fetch_or(LOADED, std::memory_order_seq_cst);
    } else {
      readers.fetch_and(~LOADED, std::memory_order_seq_cst);
    }
  }
  //! Returns true, if the block state is BLOCK_UNLOADED.
  bool IsUnloaded() const { return state == BlockState::BLOCK_UNLOADED; }
  //! The reader word: the number of readers, whether the block is loaded, and
  //! whether it is orphaned. Readers pin a loaded block without the block lock,
  //! so it is unloaded only together with checking that it has no readers.
  static constexpr int32_t READERS = (int32_t(1) << 29) - 1;
  static constexpr int32_t LOADED = int32_t(1) << 29;
  //! Set once the block handle is gone while readers remain, which then own the
  //! memory.
  static constexpr int32_t ORPHANED = int32_t(1) << 30;
  //! The most blocks a claim of a block's load can announce behind it
  static constexpr uint32_t MAX_BEHIND = 1023;
  //! Returns the number of readers.
  int32_t GetReaders() const {
    return readers.load(std::memory_order_seq_cst) & READERS;
  }
  //! Increments the number of readers prior to returning it.
  int32_t IncrementReaders() {
    return (readers.fetch_add(1, std::memory_order_seq_cst) + 1) & READERS;
  }
  //! Removes a reader, returning the reader word before.
  int32_t ReleaseReader() {
    return readers.fetch_sub(1, std::memory_order_seq_cst);
  }
  //! Releases a pin without the block lock unless the block needs the buffer
  //! manager to release it, returning whether it did.
  bool TryUnpinFast() {
    if (buffer_type == FileBufferType::TINY_BUFFER) {
      return true;
    }
#ifdef DUCKDB_DEBUG_DESTROY_BLOCKS
    return false;
#else
    if (DestroyedUponUnpin()) {
      return false;
    }
    SetReferenced();
    if ((ReleaseReader() & ~LOADED) == ORPHANED + 1) {
      ReleaseOrphan();
    }
    return true;
#endif
  }
  //! Frees an orphaned block whose last reader is gone.
  void ReleaseOrphan();
  //! Claims the block's load, for a caller that claims the loads of the
  //! [behind] blocks behind it next
  bool TryClaim(uint32_t behind = 0) {
    D_ASSERT(behind <= MAX_BEHIND);
    uint32_t free = 0;
    return loading.compare_exchange_strong(free, CLAIMED + behind * BEHIND,
                                           std::memory_order_seq_cst);
  }
  //! How many blocks behind this one belong to the claim of its load; 0 when it
  //! is not loading
  uint32_t ClaimedBehind() const {
    return loading.load(std::memory_order_acquire) % KICKED / BEHIND;
  }
  bool IsLoading() const {
    return loading.load(std::memory_order_acquire) != 0;
  }
  void WaitForLoad() { std::ignore = WaitForLoad(nullptr); }
  //! Waits until the block is not loading: false when [interrupts] fire first
  bool WaitForLoad(InterruptListeners* interrupts);
  //! Wakes the waits on the block's load so that each checks its interrupt
  //! again
  void Kick();
  void FinishLoad();
  //! Adds a reader without the block lock, if the block is loaded.
  bool TryPinLoaded() {
    if (readers.fetch_add(1, std::memory_order_seq_cst) & LOADED) {
      return true;
    }
    readers.fetch_sub(1, std::memory_order_seq_cst);
    return false;
  }
  //! Marks the block unloaded if it has no readers besides [own_readers],
  //! returning whether it did.
  bool TryMarkUnloaded(int32_t own_readers = 0) {
    if ((readers.fetch_and(~LOADED, std::memory_order_seq_cst) & READERS) >
        own_readers) {
      readers.fetch_or(LOADED, std::memory_order_seq_cst);
      return false;
    }
    state = BlockState::BLOCK_UNLOADED;
    return true;
  }
  //! Called once the block handle is gone: readers that remain keep the memory
  //! alive, the last one frees it.
  void Orphan(BlockLock& l, const std::shared_ptr<BlockMemory>& self) {
    VerifyMutex(l);
    if (readers.fetch_or(ORPHANED, std::memory_order_seq_cst) & READERS) {
      orphan_owner = self;
    } else {
      Release(l);
    }
  }
  void Release(BlockLock& l);
  //! Hands over the memory's ownership of itself, taken by the last reader of
  //! an orphaned block.
  std::shared_ptr<BlockMemory> TakeOrphanOwner(BlockLock& l) {
    VerifyMutex(l);
    return std::move(orphan_owner);
  }
  //! The block handle, while it exists.
  std::shared_ptr<BlockHandle> GetOwner() const { return owner.lock(); }
  void SetOwner(const std::shared_ptr<BlockHandle>& owner_p) {
    owner = owner_p;
  }
  //! Returns the memory tag.
  MemoryTag GetMemoryTag() const { return tag; }
  SharedBudget& GetBudget() const { return budget; }
  //! Returns the file buffer type.
  FileBufferType GetBufferType() const { return buffer_type; }
  //! Returns a reference to the unique file buffer pointer while holding the
  //! block lock.
  std::unique_ptr<FileBuffer>& GetBuffer(BlockLock& l) {
    VerifyMutex(l);
    return GetBuffer();
  }
  //! Returns a reference to the unique file buffer pointer.
  std::unique_ptr<FileBuffer>& GetBuffer() { return buffer; }
  //! The buffer and its data, read on the reader word's cache line by a reader
  //! that pinned the loaded block.
  FileBuffer* GetLoadedBuffer() const { return loaded_buffer; }
  data_ptr_t GetLoadedData() const { return loaded_data; }
  //! Sets the file buffer.
  void SetBuffer(std::unique_ptr<FileBuffer> buffer_p) {
    buffer = std::move(buffer_p);
  }
  //! Marks the block as used since eviction last passed it.
  void SetReferenced() {
    if (!referenced.load(std::memory_order_relaxed)) {
      referenced.store(true, std::memory_order_relaxed);
    }
  }
  //! Clears the mark, returning whether it was set.
  bool TakeReferenced() {
    return referenced.load(std::memory_order_relaxed) &&
           referenced.exchange(false, std::memory_order_relaxed);
  }
  //! Whether the block is loaded, has its handle and nobody pins it, read
  //! without the block lock.
  bool IsUnpinnedAndLoaded() const {
    return (readers.load(std::memory_order_relaxed) &
            (READERS | LOADED | ORPHANED)) == LOADED;
  }
  //! Set the buffer destruction policy.
  void SetDestroyBufferUpon(DestroyBufferUpon destroy_buffer_upon_p) {
    D_ASSERT(destroy_buffer_upon_p != DestroyBufferUpon::KEEP_COPY);
    destroy_buffer_upon = destroy_buffer_upon_p;
  }
  //! Returns true, if the buffer is destroyed once its last reader unpins it.
  bool DestroyedUponUnpin() const {
    return destroy_buffer_upon == DestroyBufferUpon::UNPIN;
  }
  //! Returns true, if the buffer cannot be destroyed, but must be kept alive in
  //! a temporary file.
  bool MustWriteToTemporaryFile() const {
    return destroy_buffer_upon == DestroyBufferUpon::BLOCK;
  }
  //! Returns true, if eviction keeps a copy of the buffer in a temporary file
  //! when the copies have room for it.
  bool KeepsCopy() const {
    return destroy_buffer_upon == DestroyBufferUpon::KEEP_COPY;
  }
  void SetHasTemporaryFile(bool has_temporary_file_p) {
    has_temporary_file = has_temporary_file_p;
  }
  //! Returns true, if the buffer is kept in a temporary file, which a block
  //! that keeps its copy has while loaded too.
  bool HasTemporaryFile() const { return has_temporary_file; }
  void SetUsedSize(idx_t size) {
    used_size.store(size, std::memory_order_relaxed);
  }
  optional_idx GetUsedSize() const {
    const auto size = used_size.load(std::memory_order_relaxed);
    return size == DConstants::INVALID_INDEX ? optional_idx()
                                             : optional_idx(size);
  }
  //! The name of the bytes of a block that keeps a copy, set before the block
  //! is shared
  const BlockCopyName& GetCopyName() const { return copy_name; }
  void SetCopyName(const BlockCopyName& name) { copy_name = name; }
  //! Returns the memory usage.
  idx_t GetMemoryUsage() const { return memory_usage; }
  //! Sets the memory usage.
  void SetMemoryUsage(idx_t usage) { memory_usage = usage; }
  //! Get the memory charge while holding the block lock.
  BufferPoolReservation& GetMemoryCharge(BlockLock& l) {
    VerifyMutex(l);
    return GetMemoryCharge();
  }
  //! Get the memory charge.
  BufferPoolReservation& GetMemoryCharge() { return memory_charge; }
  //! Returns true, if there is a swizzled memory pointer, else false.
  bool IsSwizzled() const { return !unswizzled; }
  //! Sets the swizzled memory pointer.
  void SetSwizzling(const char* unswizzler) { unswizzled = unswizzler; }
  //! Sets the eviction queue index, moving a loaded block to that queue.
  void SetEvictionQueueIndex(const idx_t index);
  //! Returns the eviction queue index.
  idx_t GetEvictionQueueIndex() const { return eviction_queue_idx; }

 public:
  void ChangeMemoryUsage(BlockLock& l, int64_t delta);
  //! Returns whether the block can be unloaded.
  //! The state here can change if the block lock is held.
  //! However, this method does not hold the block lock.
  bool CanUnload() const;
  std::unique_ptr<FileBuffer> UnloadAndTakeBlock(
    BlockLock& l, QueryContext context = QueryContext());
  void Unload(BlockLock& l, QueryContext context = QueryContext());

 private:
  //! A reference to the buffer manager.
  BufferManager& buffer_manager;
  //! The block id of the block.
  const block_id_t block_id;
  //! The block-level lock.
  absl::Mutex lock;
  //! Whether the block is loaded or unloaded.
  std::atomic<BlockState> state;
  //! The reader word, on a cache line of its own: concurrent readers of a block
  //! write it, and the fields they read stay shared.
  ABSL_CACHELINE_ALIGNED std::atomic<int32_t> readers;
  //! Whether the block was unpinned again since eviction last passed it.
  std::atomic<bool> referenced{false};
  static constexpr uint32_t CLAIMED = 1;
  static constexpr uint32_t AWAITED = 2;
  //! The load word's bits from here up to KICKED count the blocks behind this
  //! one that its claimer claims too
  static constexpr uint32_t BEHIND = 4;
  //! Added to an awaited load word by each Kick, whose bits from here on count
  //! kicks
  static constexpr uint32_t KICKED = BEHIND * (MAX_BEHIND + 1);
  std::atomic<uint32_t> loading{0};
  //! The file buffer type.
  const FileBufferType buffer_type;
  //! When to destroy the data buffer.
  std::atomic<DestroyBufferUpon> destroy_buffer_upon;
  //! The buffer and its data while the block is loaded, set before the reader
  //! word says so.
  FileBuffer* loaded_buffer = nullptr;
  data_ptr_t loaded_data = nullptr;
  //! The memory tag.
  ABSL_CACHELINE_ALIGNED const MemoryTag tag;
  //! A pointer to the loaded data, if any.
  std::unique_ptr<FileBuffer> buffer;
  //! The eviction queue the loaded block is in, its stripe and slot there, and
  //! the memory it counts there; guarded by that stripe's lock.
  optional_ptr<EvictionQueue> queue;
  idx_t queue_stripe = 0;
  idx_t queue_slot = 0;
  idx_t queue_bytes = 0;
  //! The block handle of this memory.
  std::weak_ptr<BlockHandle> owner;
  //! Set when the block handle went away while readers remained; the last
  //! reader releases it.
  std::shared_ptr<BlockMemory> orphan_owner;
  std::atomic<bool> has_temporary_file{false};
  std::atomic<idx_t> used_size{DConstants::INVALID_INDEX};
  BlockCopyName copy_name;
  //! The memory usage of the block when loaded.
  //! Determines the memory to reserve when pinning/loading an unloaded block.
  std::atomic<idx_t> memory_usage;
  SharedBudget& budget;
  //! The current memory reservation/usage.
  BufferPoolReservation memory_charge;
  //! Swizzled memory pointers.
  const char* unswizzled;
  //! The eviction queue index, currently only FileBufferType::MANAGED_BUFFER.
  std::atomic<idx_t> eviction_queue_idx;
};

class ABSL_CACHELINE_ALIGNED BlockHandle
  : public std::enable_shared_from_this<BlockHandle> {
 public:
  BlockHandle(BlockManager& block_manager, block_id_t block_id, MemoryTag tag,
              idx_t block_alloc_size);
  BlockHandle(BlockManager& block_manager, block_id_t block_id, MemoryTag tag,
              FileBufferType buffer_type, DestroyBufferUpon destroy_buffer_upon,
              idx_t size);
  BlockHandle(BlockManager& block_manager, block_id_t block_id, MemoryTag tag,
              std::unique_ptr<FileBuffer> buffer,
              DestroyBufferUpon destroy_buffer_upon, idx_t size,
              BufferPoolReservation&& reservation);
  ~BlockHandle();

 public:
  //! Returns a reference to the block manager.
  BlockManager& GetBlockManager() const { return block_manager; }
  //! Returns the block id.
  block_id_t BlockId() const { return block_id; }
  //! Returns the block allocation size of this block.
  idx_t GetBlockAllocSize() const { return block_alloc_size; }
  //! Returns the block header size including the 8-byte checksum.
  idx_t GetBlockHeaderSize() const { return block_header_size; }
  //! Returns the size of the block that is available for usage, as determined
  //! by the block manager that created the block. The block_alloc_size can
  //! differ from the memory_usage for blocks managed by the temporary block
  //! manager, thus, this should only be called for persistent blocks.
  idx_t GetBlockSize() const { return block_alloc_size - block_header_size; }
  //! Returns a const reference to the memory of a block.
  const BlockMemory& GetMemory() const { return memory; }
  //! Returns a reference to the memory of a block.
  BlockMemory& GetMemory() { return memory; }

 public:
  BufferHandle LoadFromBuffer(BlockLock& l, data_ptr_t data,
                              std::unique_ptr<FileBuffer> reusable_buffer,
                              BufferPoolReservation reservation);
  BufferHandle Load(QueryContext context,
                    std::unique_ptr<FileBuffer> buffer = nullptr);

 private:
  //! The block manager, which loads the block.
  BlockManager& block_manager;

  //! The block allocation size, which is determined by the block manager
  //! creating the block. For non-temporary block managers the block_alloc_size
  //! corresponds to the memory_usage. If we are pinning/loading an unloaded
  //! block, then we know how much memory to reserve. This is NOT the actual
  //! memory available on a block.
  idx_t block_alloc_size;
  //! The size of the block header, including the checksum.
  idx_t block_header_size;
  //! The block id of the block.
  const block_id_t block_id;

  //! Pointer to the underlying memory of the block.
  const std::shared_ptr<BlockMemory> memory_p;
  //! Memory for fast access to the block memory.
  BlockMemory& memory;
};

}  // namespace duckdb
