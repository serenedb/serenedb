////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/storage/buffer/block_handle.hpp"

#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/escaping.h>

#include <tuple>

#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/file_buffer.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/block.hpp"
#include "iresearch/storage/block_manager.hpp"
#include "iresearch/storage/buffer/buffer_handle.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::string BlockCopyName::ToString() const {
  unsigned char bytes[16];
  absl::big_endian::Store64(bytes, high);
  absl::big_endian::Store64(bytes + 8, low);
  std::string result;
  result.resize_and_overwrite(2 * sizeof(bytes), [&](char* buf, size_t size) {
    absl::BytesToHexStringInternal(bytes, buf, sizeof(bytes));
    return size;
  });
  return result;
}

bool BlockCopyName::TryParse(const std::string& text, BlockCopyName& result) {
  if (text.size() != 32) {
    return false;
  }
  BlockCopyName parsed;
  for (idx_t i = 0; i < 32; i++) {
    const auto c = text[i];
    uint64_t digit;
    if (c >= '0' && c <= '9') {
      digit = uint64_t(c - '0');
    } else if (c >= 'a' && c <= 'f') {
      digit = uint64_t(c - 'a' + 10);
    } else {
      return false;
    }
    auto& half = i < 16 ? parsed.high : parsed.low;
    half = (half << 4) | digit;
  }
  if (!parsed.IsSet()) {
    return false;
  }
  result = parsed;
  return true;
}

BlockMemory::BlockMemory(BufferManager& buffer_manager, block_id_t block_id_p,
                         MemoryTag tag_p, idx_t block_alloc_size_p)
  : BlockMemory(buffer_manager, block_id_p, tag_p, block_alloc_size_p,
                FileBufferType::BLOCK, DestroyBufferUpon::EVICTION) {}

BlockMemory::BlockMemory(BufferManager& buffer_manager, block_id_t block_id_p,
                         MemoryTag tag_p, idx_t block_alloc_size_p,
                         FileBufferType buffer_type_p,
                         DestroyBufferUpon destroy_buffer_upon_p)
  : buffer_manager(buffer_manager),
    block_id(block_id_p),
    state(BlockState::BLOCK_UNLOADED),
    readers(0),
    buffer_type(buffer_type_p),
    destroy_buffer_upon(destroy_buffer_upon_p),
    tag(tag_p),
    buffer(nullptr),
    memory_usage(block_alloc_size_p),
    budget(BufferPool::Get().Root()),
    unswizzled(nullptr),
    eviction_queue_idx(DConstants::INVALID_INDEX) {}

namespace {

//! Wakes the waits on a block's load when [interrupts] fire: it moves the load
//! word, which every waiter waits on
class LoadKick final : public InterruptListener {
 public:
  LoadKick(BlockMemory& memory_p, InterruptListeners* interrupts_p)
    : memory(memory_p), interrupts(interrupts_p) {
    if (interrupts) {
      interrupts->Listen(*this);
    }
  }
  ~LoadKick() {
    if (interrupts) {
      interrupts->Unlisten(*this);
    }
  }
  LoadKick(const LoadKick&) = delete;
  LoadKick& operator=(const LoadKick&) = delete;

  void Interrupted() noexcept final {
    raised.store(true, std::memory_order_seq_cst);
    memory.Kick();
  }

  BlockMemory& memory;
  InterruptListeners* interrupts;
  std::atomic<bool> raised{false};
};

}  // namespace

void BlockMemory::WaitForLoad() { std::ignore = WaitForLoad(nullptr); }

bool BlockMemory::WaitForLoad(InterruptListeners* interrupts) {
  auto current = loading.load(std::memory_order_acquire);
  if (current == 0) {
    return true;
  }
  LoadKick kick(*this, interrupts);
  TaskScheduler::BlockingScope blocking;
  while (current != 0) {
    if (!(current & AWAITED)) {
      const auto awaited = current | AWAITED;
      if (!loading.compare_exchange_weak(current, awaited,
                                         std::memory_order_seq_cst)) {
        continue;
      }
      current = awaited;
    }
    if (kick.raised.load(std::memory_order_seq_cst)) {
      return false;
    }
    loading.wait(current, std::memory_order_acquire);
    current = loading.load(std::memory_order_acquire);
  }
  return true;
}

void BlockMemory::Kick() {
  auto current = loading.load(std::memory_order_seq_cst);
  while ((current & AWAITED) &&
         !loading.compare_exchange_weak(current, current + KICKED,
                                        std::memory_order_seq_cst)) {
  }
  if (current & AWAITED) {
    loading.notify_all();
  }
}

void BlockMemory::FinishLoad() {
  if (loading.exchange(0, std::memory_order_seq_cst) & AWAITED) {
    loading.notify_all();
  }
}

BlockMemory::BlockMemory(BufferManager& buffer_manager, block_id_t block_id_p,
                         MemoryTag tag_p, std::unique_ptr<FileBuffer> buffer_p,
                         DestroyBufferUpon destroy_buffer_upon_p, idx_t size_p,
                         BufferPoolReservation&& reservation)
  : buffer_manager(buffer_manager),
    block_id(block_id_p),
    state(BlockState::BLOCK_LOADED),
    readers(LOADED),
    buffer_type(buffer_p->GetBufferType()),
    destroy_buffer_upon(destroy_buffer_upon_p),
    tag(tag_p),
    buffer(std::move(buffer_p)),
    memory_usage(size_p),
    budget(reservation.Budget()),
    memory_charge(std::move(reservation)),
    unswizzled(nullptr),
    eviction_queue_idx(DConstants::INVALID_INDEX) {
  loaded_buffer = buffer.get();
  loaded_data = buffer->GetDataMutable();
}

BlockMemory::~BlockMemory() {
  D_ASSERT(!queue);
  D_ASSERT(!buffer);
  D_ASSERT(!has_temporary_file);
  D_ASSERT(memory_charge.Size() == 0);
}

void BlockMemory::Release(BlockLock& l) {
  VerifyMutex(l);
  // Leave the eviction queue first: eviction reads the queued block until then.
  BufferPool::Get().RemoveBlock(*this);
  // The block memory is being destroyed, meaning that any unswizzled pointers
  // are now binary junk.
  SetSwizzling(nullptr);
  D_ASSERT(!GetBuffer() || GetBuffer()->GetBufferType() == GetBufferType());

  // Erase the block memory, if it is still loaded.
  if (GetBuffer() && GetState() == BlockState::BLOCK_LOADED) {
    D_ASSERT(GetMemoryCharge().Size() > 0 || GetMemoryUsage() == 0);
    SetState(BlockState::BLOCK_UNLOADED);
    GetMemoryCharge() = {};
  } else {
    D_ASSERT(GetMemoryCharge().Size() == 0);
  }
  SetBuffer(nullptr);

  try {
    if (has_temporary_file) {
      // The memory buffer lives in memory.
      // Thus, it could've been offloaded to disk, and we should remove the
      // file.
      GetBufferManager().DeleteTemporaryFile(*this);
    }
  } catch (...) {  // NOLINT
                   // FIXME: log silent exceptions.
  }
  has_temporary_file = false;
}

void BlockMemory::ReleaseOrphan() {
  std::shared_ptr<BlockMemory> owner;
  auto lock = GetLock();
  Release(lock);
  owner = TakeOrphanOwner(lock);
}

void BlockMemory::ChangeMemoryUsage(BlockLock& l, int64_t delta) {
  VerifyMutex(l);
  // FIXME: Too clever ATM. The crux here is that the unsigned overflow is
  // defined.
  // FIXME: It overflows twice to lead to the correct subtraction.
  D_ASSERT(delta < 0);
  memory_usage += static_cast<idx_t>(delta);
  GetMemoryCharge().Resize(GetMemoryUsage());
}

void BlockMemory::SetEvictionQueueIndex(const idx_t index) {
  // The index can only be set once.
  D_ASSERT(eviction_queue_idx == DConstants::INVALID_INDEX);
  // It can only be set for managed buffers (for now).
  D_ASSERT(GetBufferType() == FileBufferType::MANAGED_BUFFER);
  auto l = GetLock();
  auto& pool = BufferPool::Get();
  const bool queued = queue != nullptr;
  pool.RemoveBlock(*this);
  eviction_queue_idx = index;
  if (queued) {
    pool.AddBlock(*this);
  }
}

bool BlockMemory::CanUnload() const {
  if (GetState() == BlockState::BLOCK_UNLOADED) {
    // The block has already been unloaded.
    return false;
  }
  if (readers.load(std::memory_order_seq_cst) & (READERS | ORPHANED)) {
    // There are active readers, or the last one is about to release the block.
    return false;
  }
  // The block memory cannot be destroyed upon eviction/unpinning.
  // In order to unload this block we need to write it to a temporary buffer.
  // However, without a temporary directory, we cannot unload.
  return !MustWriteToTemporaryFile() ||
         GetBufferManager().HasTemporaryDirectory();
}

std::unique_ptr<FileBuffer> BlockMemory::UnloadAndTakeBlock(
  BlockLock& l, QueryContext context) {
  VerifyMutex(l);

  if (GetState() == BlockState::BLOCK_UNLOADED) {
    // The block was already unloaded: nothing to do.
    return nullptr;
  }
  D_ASSERT(IsSwizzled());
  if (!TryMarkUnloaded()) {
    // A reader pinned the block without the block lock.
    return nullptr;
  }

  const DestroyBufferUpon destroy_upon = destroy_buffer_upon;
  const auto must_write = destroy_upon == DestroyBufferUpon::BLOCK;
  if (must_write ||
      (destroy_upon == DestroyBufferUpon::KEEP_COPY && !has_temporary_file)) {
    // A block that cannot be destroyed upon evict/unpin is written to a
    // temporary file, and one that keeps a copy gets one while the copies have
    // room.
    absl::Cleanup restore = [&] { SetState(BlockState::BLOCK_LOADED); };
    SDB_PARK_ONCE_ON_FAILURE("block_unload_before_temporary_write");
    if (must_write) {
      buffer_manager.WriteTemporaryBuffer(context, GetMemoryTag(), BlockId(),
                                          *GetBuffer(), GetUsedSize());
      has_temporary_file = true;
    } else {
      has_temporary_file = buffer_manager.TryWriteTemporaryCopy(
        context, GetMemoryTag(), BlockId(), copy_name, *GetBuffer());
    }
    std::move(restore).Cancel();
  }
  memory_charge = {};
  BufferPool::Get().RemoveBlock(*this);
  return std::move(GetBuffer());
}

void BlockMemory::Unload(BlockLock& l, QueryContext context) {
  auto block = UnloadAndTakeBlock(l, context);
  block.reset();
}

BlockHandle::BlockHandle(BlockManager& block_manager, block_id_t block_id_p,
                         MemoryTag tag_p, idx_t block_alloc_size_p)
  : block_manager(block_manager),
    block_alloc_size(block_alloc_size_p),
    block_header_size(block_manager.GetBlockHeaderSize()),
    block_id(block_id_p),
    memory_p(std::make_shared<BlockMemory>(
      block_manager.GetBufferManager(), block_id_p, tag_p, block_alloc_size)),
    memory(*memory_p) {}

BlockHandle::BlockHandle(BlockManager& block_manager, block_id_t block_id_p,
                         MemoryTag tag_p, FileBufferType buffer_type_p,
                         DestroyBufferUpon destroy_buffer_upon_p, idx_t size_p)
  : block_manager(block_manager),
    block_alloc_size(block_manager.GetBlockAllocSize()),
    block_header_size(block_manager.GetBlockHeaderSize()),
    block_id(block_id_p),
    memory_p(std::make_shared<BlockMemory>(
      block_manager.GetBufferManager(), block_id_p, tag_p, size_p,
      buffer_type_p, destroy_buffer_upon_p)),
    memory(*memory_p) {}

BlockHandle::BlockHandle(BlockManager& block_manager, block_id_t block_id_p,
                         MemoryTag tag_p, std::unique_ptr<FileBuffer> buffer_p,
                         DestroyBufferUpon destroy_buffer_upon_p, idx_t size_p,
                         BufferPoolReservation&& reservation)
  : block_manager(block_manager),
    block_alloc_size(block_manager.GetBlockAllocSize()),
    block_header_size(block_manager.GetBlockHeaderSize()),
    block_id(block_id_p),
    memory_p(std::make_shared<BlockMemory>(
      block_manager.GetBufferManager(), block_id_p, tag_p, std::move(buffer_p),
      destroy_buffer_upon_p, size_p, std::move(reservation))),
    memory(*memory_p) {}

BlockHandle::~BlockHandle() {  // NOLINT: allow internal exceptions
  {
    auto lock = memory.GetLock();
    memory.Orphan(lock, memory_p);
  }
  // Early-out for temporary blocks.
  if (block_id >= MAXIMUM_BLOCK) {
    return;
  }
  try {
    block_manager.UnregisterPersistentBlock(*this);
  } catch (...) {  // NOLINT
                   // FIXME: log silent exceptions.
  }
}

std::unique_ptr<Block> AllocateBlock(
  BlockManager& block_manager, std::unique_ptr<FileBuffer> reusable_buffer,
  block_id_t block_id) {
  // A buffer that doesn't own its memory (e.g. it adopted a pointer into a
  // memory-mapped region) cannot be reused for a different block: rewriting its
  // bytes would clobber the original block on disk through the mapping.
  if (reusable_buffer && reusable_buffer->OwnsInternalBuffer() &&
      reusable_buffer->GetHeaderSize() == block_manager.GetBlockHeaderSize()) {
    // Reusable buffer: reuse it.
    if (reusable_buffer->GetBufferType() == FileBufferType::BLOCK) {
      // Reuse the entire buffer.
      auto& block = reinterpret_cast<Block&>(*reusable_buffer);
      block.id = block_id;
      return downCast<Block>(std::move(reusable_buffer));
    }
    auto block = block_manager.CreateBlock(block_id, reusable_buffer.get());
    reusable_buffer.reset();
    return block;
  }

  // Not a reusable buffer: allocate a new block.
  return block_manager.CreateBlock(block_id, nullptr);
}

BufferHandle BlockHandle::LoadFromBuffer(
  BlockLock& l, data_ptr_t data, std::unique_ptr<FileBuffer> reusable_buffer,
  BufferPoolReservation reservation) {
  memory.VerifyMutex(l);
  // Copy the data of the file buffer into the block.
  D_ASSERT(memory.GetState() != BlockState::BLOCK_LOADED);
  auto block =
    AllocateBlock(block_manager, std::move(reusable_buffer), block_id);
  memcpy(block->InternalBuffer(), data, block->AllocSize());
  memory.GetBuffer() = std::move(block);
  memory.SetState(BlockState::BLOCK_LOADED);
  memory.IncrementReaders();
  memory.GetMemoryCharge() = std::move(reservation);
  BufferPool::Get().AddBlock(memory);
  return BufferHandle(shared_from_this(), memory.GetBuffer());
}

BufferHandle BlockHandle::Load(QueryContext context,
                               std::unique_ptr<FileBuffer> reusable_buffer) {
  if (memory.GetState() == BlockState::BLOCK_LOADED) {
    // The block has already been loaded.
    D_ASSERT(memory.GetBuffer());
    memory.IncrementReaders();
    return BufferHandle(shared_from_this(), memory.GetBuffer());
  }

  if (BlockId() < MAXIMUM_BLOCK) {
    auto block =
      AllocateBlock(block_manager, std::move(reusable_buffer), block_id);
    block_manager.Read(context, *block);
    memory.GetBuffer() = std::move(block);
  } else {
    if (!memory.HasTemporaryFile()) {
      // The buffer was destroyed upon unpin/evict, so there is no temporary
      // buffer to read.
      return BufferHandle();
    }
    auto& buffer_manager = memory.GetBufferManager();
    auto& buffer = memory.GetBuffer();
    buffer = buffer_manager.ReadTemporaryBuffer(
      context, memory.GetMemoryTag(), *this, std::move(reusable_buffer));
    if (!buffer) {
      // the copy of a block that has a name is gone: its owner reads the bytes
      // again
      memory.SetHasTemporaryFile(false);
      return BufferHandle();
    }
    memory.SetHasTemporaryFile(memory.KeepsCopy());
    SDB_PARK_ONCE_ON_FAILURE("block_load_before_loaded");
  }
  memory.SetState(BlockState::BLOCK_LOADED);
  memory.IncrementReaders();
  BufferPool::Get().AddBlock(memory);
  return BufferHandle(shared_from_this(), memory.GetBuffer());
}

}  // namespace duckdb
