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

#include "iresearch/storage/standard_buffer_manager.hpp"

#include <absl/base/dynamic_annotations.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/enums/memory_tag.hpp"
#include "iresearch/common/enums/storage_block_prefetch.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/random_engine.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/callback_async_task.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/storage/block_allocator.hpp"
#include "iresearch/storage/block_copy_store.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/in_memory_block_manager.hpp"
#include "iresearch/storage/temporary_file_manager.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {
namespace {

struct BlockFileSizes {
  idx_t block_size;
  idx_t block_header_size;
  idx_t stored_size;
};

}  // namespace

static FileBufferType FileBufferTypeOf(MemoryTag tag) {
  return tag == MemoryTag::EXTERNAL_FILE_CACHE ? FileBufferType::EXTERNAL_FILE
                                               : FileBufferType::MANAGED_BUFFER;
}

#ifdef DUCKDB_DEBUG_DESTROY_BLOCKS
static void WriteGarbageIntoBuffer(BlockLock& lock, BlockMemory& memory) {
  auto& buffer = memory.GetBuffer(lock);
  if (!buffer->OwnsInternalBuffer()) {
    // don't write garbage into mmap buffers
    // this would directly be written back into the file
    return;
  }
  memset(buffer->GetDataMutable(), 0xa5,
         buffer->Size());  // 0xa5 is default memory in debug mode
}

static void WriteGarbageIntoBuffer(BlockHandle& block) {
  auto lock = block.GetMemory().GetLock();
  WriteGarbageIntoBuffer(lock, block.GetMemory());
}
#endif

std::unique_ptr<FileBuffer> StandardBufferManager::ConstructManagedBuffer(
  idx_t size, idx_t block_header_size, std::unique_ptr<FileBuffer>&& source,
  FileBufferType type) {
  SDB_ASSERT(type != FileBufferType::BLOCK);
  std::unique_ptr<FileBuffer> result;
  if (source && source->OwnsInternalBuffer()) {
    auto tmp = std::move(source);
    D_ASSERT(tmp->AllocSize() ==
             BufferManager::GetAllocSize(size + block_header_size));
    result = std::make_unique<FileBuffer>(*tmp, type, block_header_size);
  } else {
    result = std::make_unique<FileBuffer>(BlockAllocator::Get(), type, size,
                                          block_header_size);
  }
  ABSL_ANNOTATE_MEMORY_IS_UNINITIALIZED(result->InternalBuffer(),
                                        result->AllocSize());
  return result;
}

void StandardBufferManager::SetTemporaryDirectory(const std::string& new_dir) {
  absl::MutexLock guard(temporary_directory.lock);
  if (temporary_directory.handle) {
    throw NotImplementedException(
      "Cannot switch temporary directory after the current one has been used");
  }
  temporary_directory.path = new_dir;
  no_copies.store(false, std::memory_order_relaxed);
}

StandardBufferManager::StandardBufferManager(std::string tmp)
  : BufferManager(),
    buffer_pool(BufferPool::Get()),
    temporary_id(MAXIMUM_BLOCK),
    run_copy_names(RandomEngine().NextRandomInteger64() &
                   ~BlockCopyName::OF_RUN) {
  temp_block_manager = std::make_unique<InMemoryBlockManager>(
    *this, DEFAULT_BLOCK_ALLOC_SIZE, DEFAULT_BLOCK_HEADER_STORAGE_SIZE);
  temporary_directory.path = std::move(tmp);
  const auto swap_limit =
    irs::Runtime::Get().Config().options.maximum_swap_space;
  if (swap_limit != DConstants::INVALID_INDEX) {
    temporary_directory.maximum_swap_space = swap_limit;
  }
}

StandardBufferManager::~StandardBufferManager() = default;

BufferPool& StandardBufferManager::GetBufferPool() const { return buffer_pool; }

TemporaryMemoryManager& StandardBufferManager::GetTemporaryMemoryManager() {
  return buffer_pool.GetTemporaryMemoryManager();
}

idx_t StandardBufferManager::GetUsedMemory() const {
  return buffer_pool.GetUsedMemory();
}
idx_t StandardBufferManager::GetMaxMemory() const {
  return buffer_pool.GetMaxMemory();
}

idx_t StandardBufferManager::GetUsedSwap() const {
  return temporary_directory.size_on_disk.load(std::memory_order_relaxed);
}

optional_idx StandardBufferManager::GetMaxSwap() const {
  absl::MutexLock guard(temporary_directory.lock);
  if (!temporary_directory.handle) {
    return optional_idx();
  }
  return temporary_directory.handle->GetTempFile().GetMaxSwapSpace();
}

idx_t StandardBufferManager::GetBlockAllocSize() const {
  return temp_block_manager->GetBlockAllocSize();
}

idx_t StandardBufferManager::GetBlockSize() const {
  return temp_block_manager->GetBlockSize();
}

idx_t StandardBufferManager::GetOperatorMemoryLimit() const {
  return GetBufferPool().GetOperatorMemoryLimit();
}

BufferPoolReservation StandardBufferManager::EvictBlocksOrThrow(
  QueryContext context, MemoryTag tag, idx_t memory_delta,
  std::unique_ptr<FileBuffer>* buffer, const char* error_message) {
  auto reservation =
    buffer_pool.EvictBlocks(context, tag, memory_delta, buffer);
  if (!reservation) {
    throw OutOfMemoryException(
      error_message, StringUtil::BytesToHumanReadableString(memory_delta),
      absl::StrCat(" (",
                   StringUtil::BytesToHumanReadableString(GetUsedMemory()), "/",
                   StringUtil::BytesToHumanReadableString(GetMaxMemory()),
                   " used)", InMemoryWarning()));
  }
  return reservation;
}

std::shared_ptr<BlockHandle> StandardBufferManager::RegisterTransientMemory(
  const idx_t size, BlockManager& block_manager) {
  D_ASSERT(size <= block_manager.GetBlockSize());

  // This comparison is the reason behind passing block_size through transient
  // memory creation. Otherwise, any non-default block size would register as
  // small memory, causing problems when trying to convert that memory to
  // consistent blocks later on.
  if (size < block_manager.GetBlockSize()) {
    return RegisterSmallMemory(MemoryTag::IN_MEMORY_TABLE, size);
  }

  auto buffer_handle =
    Allocate(MemoryTag::IN_MEMORY_TABLE, &block_manager, false);
  return buffer_handle.GetBlockHandle();
}

std::shared_ptr<BlockHandle> StandardBufferManager::RegisterSmallMemory(
  MemoryTag tag, const idx_t size) {
  D_ASSERT(size < GetBlockSize());
  auto reservation =
    EvictBlocksOrThrow(QueryContext(), tag, size, nullptr,
                       "could not allocate block of size %s%s");

  auto buffer = ConstructManagedBuffer(size, DEFAULT_BLOCK_HEADER_STORAGE_SIZE,
                                       nullptr, FileBufferType::TINY_BUFFER);

  // Create a new block pointer for this block.
  auto result = std::make_shared<BlockHandle>(
    *temp_block_manager, ++temporary_id, tag, std::move(buffer),
    DestroyBufferUpon::BLOCK, size, std::move(reservation));
  result->GetMemory().SetOwner(result);
#ifdef DUCKDB_DEBUG_DESTROY_BLOCKS
  // Initialize the memory with garbage data
  WriteGarbageIntoBuffer(*result);
#endif
  return result;
}

std::shared_ptr<BlockHandle> StandardBufferManager::RegisterMemory(
  MemoryTag tag, idx_t block_size, idx_t block_header_size, bool can_destroy,
  QueryContext context) {
  auto alloc_size = GetAllocSize(block_size + block_header_size);

  // Evict blocks until there is enough memory to store the buffer.
  std::unique_ptr<FileBuffer> reusable_buffer;
  auto res = EvictBlocksOrThrow(context, tag, alloc_size, &reusable_buffer,
                                "could not allocate block of size %s%s");

  // Create a new buffer and a block to hold the buffer.
  auto buffer =
    ConstructManagedBuffer(block_size, block_header_size,
                           std::move(reusable_buffer), FileBufferTypeOf(tag));
  const auto destroy_buffer_upon =
    can_destroy ? DestroyBufferUpon::EVICTION : DestroyBufferUpon::BLOCK;
  auto result = std::make_shared<BlockHandle>(
    *temp_block_manager, ++temporary_id, tag, std::move(buffer),
    destroy_buffer_upon, alloc_size, std::move(res));
  result->GetMemory().SetOwner(result);
  return result;
}

std::shared_ptr<BlockHandle> StandardBufferManager::RegisterUnloadedMemory(
  MemoryTag tag, idx_t block_size, DestroyBufferUpon destroy_buffer_upon,
  const BlockCopyName& copy_name) {
  auto result = std::make_shared<BlockHandle>(
    *temp_block_manager, ++temporary_id, tag, FileBufferTypeOf(tag),
    destroy_buffer_upon, GetAllocSize(block_size));
  auto& memory = result->GetMemory();
  memory.SetOwner(result);
  if (memory.KeepsCopy() && CopiesAllowed()) {
    if (copy_name.IsSet()) {
      memory.SetCopyName(copy_name);
      auto copies = FindCopies();
      memory.SetHasTemporaryFile(copies && copies->Hold(copy_name));
    } else {
      memory.SetCopyName({BlockCopyName::OF_RUN | run_copy_names,
                          NumericCast<uint64_t>(result->BlockId())});
    }
  }
  return result;
}

bool StandardBufferManager::CopiesAllowed() {
  return Settings::Get<ExternalFileCacheSpillSetting>(
           irs::Runtime::Get().Config()) &&
         HasTemporaryDirectory();
}

idx_t StandardBufferManager::CopyLimit() {
  const auto limit =
    irs::Runtime::Get().Config().options.external_file_cache_spill_size;
  return limit != DConstants::INVALID_INDEX
           ? limit
           : temporary_directory.handle->GetTempFile()
               .GetMaxSwapSpace()
               .GetIndex();
}

optional_ptr<BlockCopyStore> StandardBufferManager::FindCopies() {
  {
    absl::MutexLock guard(temporary_directory.lock);
    if (temporary_directory.handle) {
      return &temporary_directory.handle->GetCopies();
    }
  }
  if (no_copies.load(std::memory_order_relaxed)) {
    return nullptr;
  }
  auto& fs = irs::Runtime::Get().Files();
  if (!fs.DirectoryExists(
        fs.JoinPath(GetTemporaryDirectory(), BlockCopyStore::DIRECTORY))) {
    no_copies.store(true, std::memory_order_relaxed);
    return nullptr;
  }
  RequireTemporaryDirectory();
  return &temporary_directory.handle->GetCopies();
}

BufferHandle StandardBufferManager::PinNew(
  std::shared_ptr<BlockHandle>& block) {
#ifdef DUCKDB_DEBUG_DESTROY_BLOCKS
  // Initialize the memory with garbage data
  WriteGarbageIntoBuffer(*block);
#endif
  auto& memory = block->GetMemory();
  memory.IncrementReaders();
  buffer_pool.AddBlock(memory);
  return BufferHandle(block, memory.GetLoadedBuffer());
}

std::shared_ptr<BlockHandle> StandardBufferManager::AllocateTemporaryMemory(
  MemoryTag tag, idx_t block_size, bool can_destroy) {
  auto block = RegisterMemory(tag, block_size,
                              Storage::DEFAULT_BLOCK_HEADER_SIZE, can_destroy);
  buffer_pool.AddBlock(block->GetMemory());
  return block;
}

std::shared_ptr<BlockHandle> StandardBufferManager::AllocateMemory(
  MemoryTag tag, BlockManager* block_manager, bool can_destroy) {
  auto block = RegisterMemory(tag, block_manager->GetBlockSize(),
                              block_manager->GetBlockHeaderSize(), can_destroy);
  buffer_pool.AddBlock(block->GetMemory());
  return block;
}

BufferHandle StandardBufferManager::Allocate(MemoryTag tag,
                                             BlockManager* block_manager,
                                             bool can_destroy) {
  return Allocate(QueryContext(), tag, block_manager, can_destroy);
}

BufferHandle StandardBufferManager::Allocate(MemoryTag tag, idx_t block_size,
                                             bool can_destroy) {
  return Allocate(QueryContext(), tag, block_size, can_destroy);
}

BufferHandle StandardBufferManager::Allocate(QueryContext context,
                                             MemoryTag tag, idx_t block_size,
                                             bool can_destroy) {
  auto block = RegisterMemory(
    tag, block_size, Storage::DEFAULT_BLOCK_HEADER_SIZE, can_destroy, context);
  return PinNew(block);
}

BufferHandle StandardBufferManager::Allocate(QueryContext context,
                                             MemoryTag tag,
                                             BlockManager* block_manager,
                                             bool can_destroy) {
  auto block =
    RegisterMemory(tag, block_manager->GetBlockSize(),
                   block_manager->GetBlockHeaderSize(), can_destroy, context);
  return PinNew(block);
}

void StandardBufferManager::BatchRead(QueryContext context, PrefetchRun& run) {
  idx_t block_count = run.handles.size();

  // Allocate a buffer to hold the data of all blocks.
  auto block_alloc_size = run.handles[0]->GetBlockAllocSize();
  auto total_block_size = block_count * block_alloc_size;
  // prefetching is best effort, on memory pressure the run is left for the scan
  // to pin its blocks on demand
  std::unique_ptr<FileBuffer> staging_reuse;
  auto staging_result =
    buffer_pool.EvictBlocks(context, MemoryTag::BASE_TABLE,
                            GetAllocSize(total_block_size), &staging_reuse);
  if (!staging_result) {
    return;
  }
  // the reservation is held for the staging buffer's lifetime, released when
  // this function returns
  auto intermediate_buffer =
    ConstructManagedBuffer(total_block_size, 0, std::move(staging_reuse),
                           FileBufferType::MANAGED_BUFFER);

  // perform a batch read of the blocks into the buffer
  auto& block_manager = run.handles[0]->GetBlockManager();
  block_manager.ReadBlocks(context, *intermediate_buffer, run.first_block,
                           block_count);

  // the blocks are read, now assign them to the individual block handles
  for (idx_t block_idx = 0; block_idx < block_count; block_idx++) {
    auto& handle = run.handles[block_idx];
    D_ASSERT(handle->BlockId() ==
             run.first_block + NumericCast<block_id_t>(block_idx));

    // reserve memory for the block
    auto& block_memory = handle->GetMemory();
    idx_t required_memory = block_memory.GetMemoryUsage();
    std::unique_ptr<FileBuffer> reusable_buffer;
    auto block_result = buffer_pool.EvictBlocks(
      context, block_memory.GetMemoryTag(), required_memory, &reusable_buffer);
    if (!block_result) {
      // the remaining blocks do not fit next to what the pool holds, the scan
      // pins them on demand
      return;
    }
    // load the block, the handle is not kept, the scan pins it again before it
    // can be evicted
    BufferHandle buf;
    {
      auto lock = block_memory.GetLock();
      if (block_memory.GetState() == BlockState::BLOCK_LOADED) {
        continue;
      }
      auto block_ptr =
        intermediate_buffer->InternalBuffer() + block_idx * block_alloc_size;
      buf = handle->LoadFromBuffer(lock, block_ptr, std::move(reusable_buffer),
                                   std::move(block_result));
    }
  }
}

std::vector<StandardBufferManager::PrefetchRun>
StandardBufferManager::RegisterPrefetch(
  std::vector<std::shared_ptr<BlockHandle>>& handles) {
  // figure out which set of blocks we should load
  std::map<block_id_t, std::shared_ptr<BlockHandle>> to_be_loaded;
  for (auto& handle : handles) {
    if (handle->GetMemory().GetState() != BlockState::BLOCK_LOADED) {
      to_be_loaded.insert(std::make_pair(handle->BlockId(), handle));
    }
  }
  std::vector<PrefetchRun> plan;
  if (to_be_loaded.empty()) {
    return plan;
  }
  // each run is read with a single pread into one staging buffer, cap the read
  // size
  static constexpr idx_t MAX_PREFETCH_RUN_SIZE = 32ULL * 1024 * 1024;
  const idx_t block_size = to_be_loaded.begin()->second->GetBlockAllocSize();
  for (auto it = to_be_loaded.begin(); it != to_be_loaded.end(); ++it) {
    auto& entry = *it;
    bool new_run =
      plan.empty() || plan.back().first_block +
                          NumericCast<block_id_t>(plan.back().handles.size()) !=
                        entry.first;
    if (!new_run) {
      const auto run_size = plan.back().handles.size() * block_size;
      auto next = std::next(it);
      // a lone trailing block is not worth a run of its own, let a run within
      // the cap grow by it instead
      const bool last_of_region =
        next == to_be_loaded.end() || next->first != entry.first + 1;
      new_run = run_size + block_size > MAX_PREFETCH_RUN_SIZE &&
                !(last_of_region && run_size <= MAX_PREFETCH_RUN_SIZE);
    }
    if (new_run) {
      // the block is not adjacent to the previous block or the run is full,
      // start a new run
      plan.push_back(PrefetchRun{entry.first, {}});
    }
    plan.back().handles.push_back(std::move(entry.second));
  }
  return plan;
}

void StandardBufferManager::ExecutePrefetch(QueryContext context,
                                            std::vector<PrefetchRun>& plan) {
  for (auto& run : plan) {
    if (run.handles.size() == 1 && Settings::Get<StorageBlockPrefetchSetting>(
                                     irs::Runtime::Get().Config()) !=
                                     StorageBlockPrefetch::DEBUG_FORCE_ALWAYS) {
      // skip runs of a single block unless debug_force_always is set, a single
      // read cannot be batched
      continue;
    }
    BatchRead(context, run);
  }
}

void StandardBufferManager::Prefetch(
  QueryContext context, std::vector<std::shared_ptr<BlockHandle>>& handles) {
  auto plan = RegisterPrefetch(handles);
  ExecutePrefetch(context, plan);
}

std::vector<std::unique_ptr<AsyncTask>>
StandardBufferManager::CreatePrefetchTasks(
  QueryContext context, std::vector<std::shared_ptr<BlockHandle>>& handles) {
  auto plan = RegisterPrefetch(handles);
  std::vector<std::unique_ptr<AsyncTask>> tasks;
  tasks.reserve(plan.size());
  for (auto& run : plan) {
    // the io size is the number of bytes this run will read
    auto io_size = run.handles.size() * run.handles[0]->GetBlockAllocSize();
    tasks.push_back(std::make_unique<CallbackAsyncTask>(
      [this, context, run = std::move(run)]() mutable {
        BatchRead(context, run);
      },
      io_size));
  }
  return tasks;
}

BufferHandle StandardBufferManager::Pin(std::shared_ptr<BlockHandle>& handle) {
  return Pin(QueryContext(), handle);
}

BufferHandle StandardBufferManager::Pin(const QueryContext& context,
                                        std::shared_ptr<BlockHandle>& handle) {
  auto& block_memory = handle->GetMemory();
  // Tiny buffers stay loaded and count no readers, so their pins own the block.
  if (block_memory.GetBufferType() == FileBufferType::TINY_BUFFER) {
    return BufferHandle(handle, block_memory.GetLoadedBuffer());
  }
  if (block_memory.TryPinLoaded()) {
    return BufferHandle(block_memory, block_memory.GetLoadedBuffer());
  }
  while (!block_memory.TryClaim()) {
    block_memory.WaitForLoad();
    if (block_memory.TryPinLoaded()) {
      return BufferHandle(block_memory, block_memory.GetLoadedBuffer());
    }
  }
  absl::Cleanup finish = [&] { block_memory.FinishLoad(); };
  return LoadClaimed(context, handle);
}

BufferHandle StandardBufferManager::LoadClaimed(
  const QueryContext& context, std::shared_ptr<BlockHandle>& handle) {
  // we need to be careful not to return the BufferHandle to this block while
  // holding the BlockHandle's lock as exiting this function's scope may cause
  // the destructor of the BufferHandle to be called while holding the lock the
  // destructor calls Unpin, which grabs the BlockHandle's lock again, causing a
  // deadlock
  BufferHandle buf;

  auto& block_memory = handle->GetMemory();
  const auto has_source = [&] {
    return block_memory.BlockId() < MAXIMUM_BLOCK ||
           block_memory.HasTemporaryFile();
  };
  if (block_memory.GetState() == BlockState::BLOCK_LOADED || !has_source()) {
    auto lock = block_memory.GetLock();
    if (block_memory.GetState() == BlockState::BLOCK_LOADED) {
      buf = handle->Load(context);
    } else if (!has_source()) {
      return buf;
    }
  }
  if (buf.IsValid()) {
    return buf;
  }

  // evict blocks until we have space for the current block
  std::unique_ptr<FileBuffer> reusable_buffer;
  auto reservation = EvictBlocksOrThrow(
    context, block_memory.GetMemoryTag(), block_memory.GetMemoryUsage(),
    &reusable_buffer, "failed to pin block of size %s%s");

  // lock the handle again and repeat the check (in case anybody loaded in the
  // meantime)
  auto lock = block_memory.GetLock();
  // check if the block is already loaded
  if (block_memory.GetState() == BlockState::BLOCK_LOADED) {
    // the block is loaded, increment the reader count and return a pointer to
    // the handle
    buf = handle->Load(context);
  } else {
    // now we can actually load the current block
    buf = handle->Load(context, std::move(reusable_buffer));
    if (!buf.IsValid()) {
      return buf;  // Buffer was destroyed (e.g., due to
                   // DestroyBufferUpon::Eviction)
    }
    auto& memory_charge = block_memory.GetMemoryCharge(lock);
    memory_charge = std::move(reservation);
    // in the case of a variable sized block, the buffer may be smaller than a
    // full block.
    auto& buffer = *block_memory.GetBuffer(lock);
    if (buffer.OwnsInternalBuffer()) {
      int64_t delta = NumericCast<int64_t>(buffer.AllocSize()) -
                      NumericCast<int64_t>(block_memory.GetMemoryUsage());
      if (delta) {
        block_memory.ChangeMemoryUsage(lock, delta);
      }
      D_ASSERT(block_memory.GetMemoryUsage() == buffer.AllocSize());
    }
  }

  // we should have a valid BufferHandle by now, either because the block was
  // already loaded, or because we loaded it return it without holding the
  // BlockHandle's lock
  D_ASSERT(buf.IsValid());
  return buf;
}

void StandardBufferManager::VerifyZeroReaders(BlockLock& lock,
                                              BlockMemory& memory) {
#ifdef DUCKDB_DEBUG_DESTROY_BLOCKS
  std::unique_ptr<FileBuffer> replacement_buffer;
  auto& block_allocator = BlockAllocator::Get();
  auto& buffer = memory.GetBuffer(lock);
  auto block_header_size = buffer->GetHeaderSize();
  auto alloc_size = buffer->AllocSize() - block_header_size;
  if (memory.GetBufferType() == FileBufferType::BLOCK) {
    auto block = reinterpret_cast<Block*>(buffer.get());
    replacement_buffer = std::make_unique<Block>(block_allocator, block->id,
                                                 alloc_size, block_header_size);
  } else {
    replacement_buffer = std::make_unique<FileBuffer>(
      block_allocator, buffer->GetBufferType(), alloc_size, block_header_size);
  }
  memcpy(replacement_buffer->GetDataMutable(), buffer->GetData(),
         buffer->Size());
  WriteGarbageIntoBuffer(lock, memory);
  buffer = std::move(replacement_buffer);
  memory.SetState(BlockState::BLOCK_LOADED);
#endif
}

void StandardBufferManager::Unpin(BlockMemory& memory) {
  if (memory.TryUnpinFast()) {
    return;
  }
  memory.SetReferenced();
  // The memory may be gone once the reader is released, unless the block is
  // orphaned: whatever the last reader does after that happens under the block
  // lock, which the block handle's destructor takes too.
  std::shared_ptr<BlockMemory> owner;
  auto lock = memory.GetLock();
  const auto before = memory.ReleaseReader();
  if ((before & BlockMemory::READERS) != 1) {
    return;
  }
  if (memory.GetBuffer(lock)) {
    VerifyZeroReaders(lock, memory);
    if (memory.DestroyedUponUnpin()) {
      memory.Unload(lock);
    }
  }
  if (before & BlockMemory::ORPHANED) {
    memory.Release(lock);
    owner = memory.TakeOrphanOwner(lock);
  }
}

BlockLoad StandardBufferManager::PrepareLoad(BlockMemory& memory,
                                             idx_t block_size) {
  std::unique_ptr<FileBuffer> reusable_buffer;
  auto reservation = EvictBlocksOrThrow(
    QueryContext(), memory.GetMemoryTag(), memory.GetMemoryUsage(),
    &reusable_buffer, "failed to pin block of size %s%s");
  auto buffer = ConstructManagedBuffer(
    block_size, 0, std::move(reusable_buffer), memory.GetBufferType());
  D_ASSERT(buffer->AllocSize() == memory.GetMemoryUsage());
  return {std::move(buffer), std::move(reservation)};
}

BufferHandle StandardBufferManager::CompleteLoad(BlockMemory& memory,
                                                 BlockLoad load) {
  auto lock = memory.GetLock();
  D_ASSERT(memory.IsUnloaded());
  memory.GetBuffer(lock) = std::move(load.buffer);
  memory.GetMemoryCharge(lock) = std::move(load.reservation);
  memory.SetState(BlockState::BLOCK_LOADED);
  memory.IncrementReaders();
  buffer_pool.AddBlock(memory);
  return BufferHandle(memory, memory.GetBuffer(lock).get());
}

void StandardBufferManager::Discard(BlockMemory& memory) {
  std::unique_ptr<FileBuffer> buffer;
  auto lock = memory.GetLock();
  if (memory.HasTemporaryFile()) {
    auto& name = memory.GetCopyName();
    if (name.IsSet()) {
      // the bytes are no longer those of the file: no later block reads the
      // copy
      temporary_directory.handle->GetCopies().Remove(name);
    } else {
      DeleteTemporaryFile(memory);
    }
    memory.SetHasTemporaryFile(false);
  }
  if (memory.GetState() == BlockState::BLOCK_LOADED) {
    if (memory.TryMarkUnloaded()) {
      memory.GetMemoryCharge(lock) = {};
      buffer_pool.RemoveBlock(memory);
      buffer = std::move(memory.GetBuffer(lock));
    } else {
      memory.SetDestroyBufferUpon(DestroyBufferUpon::UNPIN);
    }
  }
}

bool StandardBufferManager::HasTemporaryCopy(const BlockMemory& memory) {
  if (!memory.HasTemporaryFile()) {
    return false;
  }
  const auto& name = memory.GetCopyName();
  if (!name.IsSet()) {
    return true;
  }
  const auto copies = FindCopies();
  return copies && copies->Contains(name);
}

void StandardBufferManager::SetMemoryLimit(idx_t limit) {
  buffer_pool.SetLimit(limit, InMemoryWarning());
}

void StandardBufferManager::SetSwapLimit(optional_idx limit) {
  absl::MutexLock guard(temporary_directory.lock);
  if (temporary_directory.handle) {
    temporary_directory.handle->GetTempFile().SetMaxSwapSpace(limit);
  } else {
    temporary_directory.maximum_swap_space = limit;
  }
}

std::vector<MemoryInformation> StandardBufferManager::GetMemoryUsageInfo()
  const {
  std::vector<MemoryInformation> result;
  for (idx_t k = 0; k < MEMORY_TAG_COUNT; k++) {
    MemoryInformation info;
    info.tag = MemoryTag(k);
    info.size = buffer_pool.GetTagMemory(info.tag);
    info.evicted_data =
      buffer_pool.evicted_data_per_tag[k].load(std::memory_order_relaxed);
    info.evictions = buffer_pool.GetEvictions(MemoryTag(k));
    info.temporary_writes =
      buffer_pool.temporary_writes_per_tag[k].load(std::memory_order_relaxed);
    info.temporary_reads =
      buffer_pool.temporary_reads_per_tag[k].load(std::memory_order_relaxed);
    result.push_back(info);
  }
  return result;
}

std::string StandardBufferManager::GetTemporaryPath(block_id_t id) {
  auto& fs = irs::Runtime::Get().Files();
  return fs.JoinPath(temporary_directory.path,
                     absl::StrCat(temporary_directory.handle->GetFilePrefix(),
                                  "block-", id, ".block"));
}

void StandardBufferManager::RequireTemporaryDirectory() {
  absl::MutexLock guard(temporary_directory.lock);
  if (temporary_directory.path.empty()) {
    throw InvalidInputException(
      "Out-of-memory: cannot write buffer because no temporary directory is "
      "specified!\nTo enable "
      "temporary buffer eviction set a temporary directory using SET "
      "temp_directory='/path/to/tmp.tmp'");
  }
  if (!temporary_directory.handle) {
    // temp directory has not been created yet: initialize it
    temporary_directory.handle = std::make_unique<TemporaryDirectoryHandle>(
      temporary_directory.path, temporary_directory.size_on_disk,
      temporary_directory.maximum_swap_space);
    temporary_directory.handle->GetCopies().Load(CopyLimit());
  }
}

void StandardBufferManager::WriteTemporaryBuffer(QueryContext context,
                                                 MemoryTag tag,
                                                 block_id_t block_id,
                                                 FileBuffer& buffer,
                                                 optional_idx used_size) {
  RequireTemporaryDirectory();

  const auto block_header_size = buffer.GetHeaderSize();
  auto stored_size = buffer.AllocSize();
  if (used_size.IsValid()) {
    stored_size =
      block_header_size + std::min(used_size.GetIndex(), buffer.Size());
  }
  ABSL_ANNOTATE_MEMORY_IS_INITIALIZED(buffer.InternalBuffer(), stored_size);

  // Append to a few grouped files.
  if (TemporaryFileManager::FitsGroupedFiles(buffer)) {
    idx_t eviction_size =
      temporary_directory.handle->GetTempFile().WriteTemporaryBuffer(
        context, tag, block_id, buffer, stored_size);
    buffer_pool.evicted_data_per_tag[uint8_t(tag)].fetch_add(
      eviction_size, std::memory_order_relaxed);
    buffer_pool.temporary_writes_per_tag[uint8_t(tag)].fetch_add(
      1, std::memory_order_relaxed);
    if (context.GetClientContext()) {
      QueryProfiler::Get(*context.GetClientContext())
        .TrackBytesSpilled(eviction_size);
    }
    return;
  }

  auto path = GetTemporaryPath(block_id);
  BlockFileSizes sizes{buffer.Size(), block_header_size, stored_size};
  const idx_t file_size = sizeof(sizes) + stored_size;

  auto& fs = irs::Runtime::Get().Files();
  auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                    FileFlags::FILE_FLAGS_FILE_CREATE |
                                    FileFlags::FILE_FLAGS_DISABLE_LOGGING);
  bool size_on_disk_increased = false;
  try {
    temporary_directory.handle->GetTempFile().IncreaseSizeOnDisk(file_size);
    size_on_disk_increased = true;
    SDB_IF_FAILURE("temporary_block_file_write") {
      throw IOException("Could not write temporary file \"%s\"", path);
    }
    handle->Write(context, &sizes, sizeof(sizes), 0);
    handle->Write(context, buffer.InternalBuffer(), stored_size, sizeof(sizes));
  } catch (...) {
    // roll back the accounting and remove the partially written file
    if (size_on_disk_increased) {
      temporary_directory.handle->GetTempFile().DecreaseSizeOnDisk(file_size);
    }
    handle.reset();
    fs.RemoveFile(path);
    throw;
  }
  buffer_pool.evicted_data_per_tag[uint8_t(tag)].fetch_add(
    buffer.AllocSize(), std::memory_order_relaxed);
  buffer_pool.temporary_writes_per_tag[uint8_t(tag)].fetch_add(
    1, std::memory_order_relaxed);
  if (context.GetClientContext()) {
    QueryProfiler::Get(*context.GetClientContext())
      .TrackBytesSpilled(file_size);
  }
}

bool StandardBufferManager::TryWriteTemporaryCopy(
  QueryContext context, MemoryTag tag, block_id_t block_id,
  const BlockCopyName& copy_name, FileBuffer& buffer) noexcept try {
  if (!CopiesAllowed() ||
      (!copy_name.IsSet() && !TemporaryFileManager::FitsGroupedFiles(buffer))) {
    return false;
  }
  RequireTemporaryDirectory();
  auto& temporary_files = temporary_directory.handle->GetTempFile();
  auto& copies = temporary_directory.handle->GetCopies();
  const auto swap_limit = temporary_files.GetMaxSwapSpace().GetIndex();
  const auto copy_limit = CopyLimit();
  const auto unnamed = copy_bytes.load(std::memory_order_relaxed);
  if (copy_name.IsSet()) {
    if (!copies.TryWrite(context, copy_name, buffer,
                         copy_limit - std::min(copy_limit, unnamed))) {
      return false;
    }
    buffer_pool.temporary_writes_per_tag[uint8_t(tag)].fetch_add(
      1, std::memory_order_relaxed);
    return true;
  }
  const auto size = buffer.AllocSize();
  if (unnamed + copies.Bytes() + size > copy_limit ||
      temporary_files.GetTotalUsedSpaceInBytes() + size > swap_limit) {
    return false;
  }
  try {
    WriteTemporaryBuffer(context, tag, block_id, buffer, optional_idx());
  } catch (const OutOfMemoryException&) {
    return false;
  }
  copy_bytes.fetch_add(size, std::memory_order_relaxed);
  return true;
} catch (const std::exception&) {
  return false;
}

std::unique_ptr<FileBuffer> StandardBufferManager::ReadTemporaryBuffer(
  QueryContext context, MemoryTag tag, BlockHandle& block,
  std::unique_ptr<FileBuffer> reusable_buffer) {
  SDB_ASSERT(HasTemporaryDirectory());
  SDB_ASSERT(temporary_directory.handle);
  auto id = block.BlockId();
  auto& memory = block.GetMemory();
  if (memory.GetCopyName().IsSet()) {
    auto& copies = temporary_directory.handle->GetCopies();
    auto buffer =
      copies.Read(context, memory.GetCopyName(), memory.GetBufferType(),
                  memory.GetMemoryUsage(), std::move(reusable_buffer));
    if (buffer) {
      buffer_pool.temporary_reads_per_tag[uint8_t(tag)].fetch_add(
        1, std::memory_order_relaxed);
    }
    return buffer;
  }
  if (temporary_directory.handle->GetTempFile().HasTemporaryBuffer(id)) {
    // This is a block that was offloaded to a regular .tmp file, the file
    // contains blocks of a fixed size

    const bool keep = block.GetMemory().KeepsCopy();
    idx_t eviction_size = 0;
    auto buffer = temporary_directory.handle->GetTempFile().ReadTemporaryBuffer(
      context, id, std::move(reusable_buffer), &eviction_size, keep);
    buffer_pool.temporary_reads_per_tag[uint8_t(tag)].fetch_add(
      1, std::memory_order_relaxed);
    if (!keep) {
      buffer_pool.SubtractEvictedData(tag, eviction_size);
    }
    return buffer;
  }

  // This block contains data of variable size so we need to open it and read it
  // to get its size.
  BlockFileSizes sizes;
  auto path = GetTemporaryPath(id);
  auto& fs = irs::Runtime::Get().Files();
  auto handle = fs.OpenFile(
    path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_DISABLE_LOGGING);
  handle->Read(context, &sizes, sizeof(sizes), 0);
  const auto [block_size, block_header_size, stored_size] = sizes;

  const idx_t offset = sizeof(sizes);

  // The sizes are read off disk: validate them before using them to size an
  // allocation or to offset into the buffer.
  const auto file_size = handle->GetFileSize();
  const auto memory_usage = memory.GetMemoryUsage();
  if (block_header_size >= memory_usage ||
      block_size != memory_usage - block_header_size) {
    throw IOException(
      "Corrupt temporary file \"%s\": header size (%llu) and block size (%llu) "
      "do not match the block's %llu bytes",
      path, block_header_size, block_size, memory_usage);
  }
  if (stored_size < block_header_size || stored_size > memory_usage) {
    throw IOException(
      "Corrupt temporary file \"%s\": it stores %llu bytes of a %llu-byte "
      "block",
      path, stored_size, memory_usage);
  }
  if (offset + stored_size != file_size) {
    throw IOException(
      "Corrupt temporary file \"%s\": header describes %llu bytes but file is "
      "%llu",
      path, offset + stored_size, file_size);
  }

  // Allocate a buffer of the file's size and read the data into that buffer.
  auto buffer = ConstructManagedBuffer(block_size, block_header_size,
                                       std::move(reusable_buffer),
                                       block.GetMemory().GetBufferType());
  handle->Read(context, buffer->InternalBuffer(), stored_size, offset);

  handle.reset();
  buffer_pool.temporary_reads_per_tag[uint8_t(tag)].fetch_add(
    1, std::memory_order_relaxed);

  // Delete the file and return the buffer.
  // DeleteTemporaryFile already decrements evicted_data_per_tag for the .block
  // path; do not decrement again here or the counter underflows on every
  // read-back.
  DeleteTemporaryFile(block.GetMemory());

  return buffer;
}

void StandardBufferManager::DeleteTemporaryFile(BlockMemory& memory) {
  if (!memory.IsUnloaded() && !memory.KeepsCopy()) {
    return;
  }
  auto id = memory.BlockId();
  {
    absl::MutexLock guard(temporary_directory.lock);
    if (!temporary_directory.handle) {
      // temporary directory was not initialized yet: nothing to delete
      return;
    }
  }
  if (memory.GetCopyName().IsSet()) {
    // the copy outlives the block, for a later block of the same bytes
    temporary_directory.handle->GetCopies().Release(memory.GetCopyName());
    return;
  }

  // check if we should delete the file from the shared pool of files, or from
  // the general file system
  if (temporary_directory.handle->GetTempFile().HasTemporaryBuffer(id)) {
    idx_t eviction_size =
      temporary_directory.handle->GetTempFile().DeleteTemporaryBuffer(id);
    buffer_pool.SubtractEvictedData(memory.GetMemoryTag(), eviction_size);
    if (memory.KeepsCopy()) {
      copy_bytes.fetch_sub(memory.GetMemoryUsage(), std::memory_order_relaxed);
    }
    return;
  }

  // The file is not in the shared pool of files.
  auto& fs = irs::Runtime::Get().Files();
  auto path = GetTemporaryPath(id);
  auto metadata = fs.GetStatsIfExists(path);
  if (metadata) {
    buffer_pool.SubtractEvictedData(memory.GetMemoryTag(),
                                    memory.GetMemoryUsage());
    fs.RemoveFile(path);
    temporary_directory.handle->GetTempFile().DecreaseSizeOnDisk(
      NumericCast<idx_t>(metadata->file_size));
  }
}

std::unique_ptr<TemporaryRunFile> StandardBufferManager::CreateTemporaryRunFile(
  MemoryTag tag) {
  RequireTemporaryDirectory();
  return temporary_directory.handle->GetTempFile().CreateRunFile(
    buffer_pool.evicted_data_per_tag[uint8_t(tag)]);
}

idx_t StandardBufferManager::RoomOnDisk() {
  if (!HasTemporaryDirectory()) {
    return 0;
  }
  RequireTemporaryDirectory();
  return temporary_directory.handle->GetTempFile().Room();
}

bool StandardBufferManager::HasTemporaryDirectory() const {
  absl::MutexLock guard(temporary_directory.lock);
  return !temporary_directory.path.empty();
}

BlockManager& StandardBufferManager::GetTemporaryBlockManager() {
  return *temp_block_manager;
}

std::vector<TemporaryFileInformation>
StandardBufferManager::GetTemporaryFiles() {
  std::vector<TemporaryFileInformation> result;
  const auto directory = GetTemporaryDirectory();
  if (directory.empty()) {
    return result;
  }
  {
    absl::MutexLock temp_handle_guard(temporary_directory.lock);
    if (temporary_directory.handle) {
      result = temporary_directory.handle->GetTempFile().GetTemporaryFiles();
    }
  }
  auto& fs = irs::Runtime::Get().Files();
  fs.ListFiles(directory, [&](const std::string& name, bool is_dir) {
    if (is_dir) {
      return;
    }
    if (!absl::EndsWith(name, ".block")) {
      return;
    }

    // Another process or thread can delete the file before we can get its file
    // size.
    auto path = fs.JoinPath(directory, name);
    auto metadata = fs.GetStatsIfExists(path);
    if (!metadata) {
      return;
    }

    TemporaryFileInformation info;
    info.path = std::move(path);
    info.size = NumericCast<idx_t>(metadata->file_size);
    result.push_back(info);
  });
  return result;
}

const char* StandardBufferManager::InMemoryWarning() {
  if (HasTemporaryDirectory()) {
    return "";
  }
  return "\nDatabase is launched in in-memory mode and no temporary directory "
         "is specified."
         "\nUnused blocks cannot be offloaded to disk."
         "\n\nLaunch the database with a persistent storage back-end"
         "\nOr run SET temp_directory='/path/to/tmp.tmp'";
}

Allocator& BufferAllocator::Get(ClientContext& context) {
  return BufferManager::GetBufferManager(context).GetBufferAllocator();
}

Allocator& StandardBufferManager::GetBufferAllocator() {
  return buffer_pool.GetBufferAllocator();
}

}  // namespace duckdb
