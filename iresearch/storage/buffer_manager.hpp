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

#pragma once

#include "iresearch/common/enums/destroy_buffer_upon.hpp"
#include "iresearch/common/enums/memory_tag.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/query_context.hpp"
#include "iresearch/storage/buffer/buffer_handle.hpp"
#include "iresearch/storage/buffer/buffer_pool_reservation.hpp"
#include "iresearch/storage/buffer/temporary_file_information.hpp"
#include "iresearch/storage/storage_info.hpp"

namespace duckdb {

class BlockMemory;
class Allocator;
class TemporaryRunFile;
class AsyncTask;
class BufferPool;
class TemporaryMemoryManager;
class BlockManager;

struct BlockLoad {
  std::unique_ptr<FileBuffer> buffer;
  BufferPoolReservation reservation;
};

class BufferManager {
  friend class BufferHandle;
  friend class BlockHandle;
  friend class BlockManager;

 public:
  virtual ~BufferManager() = default;

 public:
  static BufferManager& GetBufferManager(ClientContext& context);
  static const BufferManager& GetBufferManager(const ClientContext& context);
  static idx_t GetAllocSize(const idx_t alloc_size);

 public:
  //! Allocate (temporary) memory of size block_size, and pin it.
  virtual BufferHandle Allocate(MemoryTag tag, idx_t block_size,
                                bool can_destroy = true) = 0;
  //! Allocate block-based memory and pin it.
  virtual BufferHandle Allocate(MemoryTag tag, BlockManager* block_manager,
                                bool can_destroy = true) = 0;
  virtual BufferHandle Allocate(QueryContext context, MemoryTag tag,
                                idx_t block_size, bool can_destroy = true) = 0;
  virtual BufferHandle Allocate(QueryContext context, MemoryTag tag,
                                BlockManager* block_manager,
                                bool can_destroy = true) = 0;
  //! Pin a block handle.
  virtual BufferHandle Pin(std::shared_ptr<BlockHandle>& handle) = 0;
  virtual BufferHandle Pin(const QueryContext& context,
                           std::shared_ptr<BlockHandle>& handle) = 0;
  //! Pre-fetch a series of blocks.
  //! Using this function is a performance suggestion.
  virtual void Prefetch(QueryContext context,
                        std::vector<std::shared_ptr<BlockHandle>>& handles) = 0;
  //! Creates one async task per contiguous run of blocks needing load
  virtual std::vector<std::unique_ptr<AsyncTask>> CreatePrefetchTasks(
    QueryContext context, std::vector<std::shared_ptr<BlockHandle>>& handles);
  //! Unpin a pin of block memory.
  virtual void Unpin(BlockMemory& memory) = 0;
  //! Registers an unloaded block of [block_size] bytes, without a header, which
  //! its owner loads. A block that keeps a copy and whose bytes have the name
  //! [copy_name] keeps it under that name, and starts with the copy an earlier
  //! block of the same name left
  virtual std::shared_ptr<BlockHandle> RegisterUnloadedMemory(
    MemoryTag tag, idx_t block_size, DestroyBufferUpon destroy_buffer_upon,
    const BlockCopyName& copy_name = BlockCopyName()) = 0;
  virtual BufferHandle LoadClaimed(const QueryContext& context,
                                   std::shared_ptr<BlockHandle>& handle) = 0;
  virtual BlockLoad PrepareLoad(BlockMemory& memory, idx_t block_size) = 0;
  virtual BufferHandle CompleteLoad(BlockMemory& memory, BlockLoad load) = 0;
  //! Destroys the buffer of [memory], or once its last pin is gone when it is
  //! pinned, and the copy of it a temporary file keeps
  virtual void Discard(BlockMemory& memory) = 0;
  virtual bool HasTemporaryCopy(const BlockMemory& memory) = 0;

  //! Returns the currently allocated memory.
  virtual idx_t GetUsedMemory() const = 0;
  //! Returns the maximum available memory.
  virtual idx_t GetMaxMemory() const = 0;
  //! Returns the currently used swap space.
  virtual idx_t GetUsedSwap() const = 0;
  //! Returns the maximum swap space that can be used.
  virtual optional_idx GetMaxSwap() const = 0;
  //! Returns the block allocation size for buffer-managed blocks.
  virtual idx_t GetBlockAllocSize() const = 0;
  //! Returns the block size for buffer-managed blocks.
  virtual idx_t GetBlockSize() const = 0;
  //! Returns the maximum available memory for a given query.
  virtual idx_t GetOperatorMemoryLimit() const = 0;

  //! Returns a newly registered block of memory that is smaller than the block
  //! size setting.
  virtual std::shared_ptr<BlockHandle> RegisterSmallMemory(const idx_t size);
  //! Returns a newly registered block of memory that is smaller than the block
  //! size setting and has a memory tag.
  virtual std::shared_ptr<BlockHandle> RegisterSmallMemory(
    QueryContext context, MemoryTag tag, const idx_t size) = 0;

  //! Get the buffer allocator.
  virtual Allocator& GetBufferAllocator() = 0;
  //! GetMemoryUsageInfo returns MemoryInformation for each memory tag.
  virtual std::vector<MemoryInformation> GetMemoryUsageInfo() const = 0;
  //! Set a new memory limit.
  //! Throws an exception, if the new limit is too low, meaning not enough
  //! blocks can be evicted.
  virtual void SetMemoryLimit(idx_t limit = (idx_t)-1) = 0;
  //! Set a new swap limit.
  virtual void SetSwapLimit(optional_idx limit = optional_idx()) = 0;

  //! Get the block manager used for in-memory data
  virtual BlockManager& GetTemporaryBlockManager() = 0;
  //! Get the temporary file information of each temporary file.
  virtual std::vector<TemporaryFileInformation> GetTemporaryFiles() = 0;
  //! Get the path to the temporary file directory.
  virtual std::string GetTemporaryDirectory() const = 0;
  //! Set the path to the temporary file directory.
  virtual void SetTemporaryDirectory(const std::string& new_dir) = 0;
  //! Returns true, if the path to the temporary file directory is not empty.
  virtual bool HasTemporaryDirectory() const = 0;
  virtual std::unique_ptr<TemporaryRunFile> CreateTemporaryRunFile(
    MemoryTag tag) = 0;
  virtual idx_t RoomOnDisk() = 0;

  //! Construct a managed buffer.
  virtual std::unique_ptr<FileBuffer> ConstructManagedBuffer(
    idx_t size, idx_t block_header_size, std::unique_ptr<FileBuffer>&& source,
    FileBufferType type = FileBufferType::MANAGED_BUFFER) = 0;
  //! Get the buffer pool.
  virtual BufferPool& GetBufferPool() const = 0;
  //! Get the manager assigning reservations for temporary memory, e.g., for
  //! query intermediates.
  virtual TemporaryMemoryManager& GetTemporaryMemoryManager() = 0;

  //! Write a temporary file buffer.
  virtual void WriteTemporaryBuffer(QueryContext context, MemoryTag tag,
                                    block_id_t block_id, FileBuffer& buffer,
                                    optional_idx used_size) = 0;
  //! Write the copy of a temporary file buffer that a block keeps, while the
  //! copies have room for it; returns whether it was written. A copy with a
  //! name [copy_name] outlives the block.
  virtual bool TryWriteTemporaryCopy(QueryContext context, MemoryTag tag,
                                     block_id_t block_id,
                                     const BlockCopyName& copy_name,
                                     FileBuffer& buffer) noexcept = 0;
  //! Read a temporary buffer.
  virtual std::unique_ptr<FileBuffer> ReadTemporaryBuffer(
    QueryContext context, MemoryTag tag, BlockHandle& block,
    std::unique_ptr<FileBuffer> buffer) = 0;
  //! Delete the temporary file containing the block memory.
  virtual void DeleteTemporaryFile(BlockMemory& memory) = 0;
};

}  // namespace duckdb
