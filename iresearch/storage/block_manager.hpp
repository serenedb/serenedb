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

#include <absl/synchronization/mutex.h>

#include "iresearch/common/common.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/query_context.hpp"
#include "iresearch/storage/block.hpp"
#include "iresearch/storage/storage_info.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

class BlockHandle;
class BufferManager;

//! BlockManager is an abstract representation to manage blocks. When writing or
//! reading blocks, the BlockManager creates and accesses them. The concrete
//! types implement specific block storage strategies.
class BlockManager {
 public:
  BlockManager() = delete;
  BlockManager(BufferManager& buffer_manager,
               const optional_idx block_alloc_size_p,
               const optional_idx block_header_size_p);
  virtual ~BlockManager() = default;

  //! The buffer manager
  BufferManager& buffer_manager;

 public:
  BufferManager& GetBufferManager() const { return buffer_manager; }
  virtual std::unique_ptr<Block> CreateBlock(block_id_t block_id,
                                             FileBuffer* source_buffer) = 0;
  //! Read the content of the block from disk
  virtual void Read(QueryContext context, Block& block) = 0;
  //! Read the content of the block from disk
  virtual void ReadBlocks(QueryContext context, FileBuffer& buffer,
                          block_id_t start_block, idx_t block_count) = 0;

  //! Register a block of a given allocation size instead of the block manager's
  //! nominal one
  std::shared_ptr<BlockHandle> RegisterBlock(block_id_t block_id,
                                             idx_t block_alloc_size);

  void UnregisterPersistentBlock(BlockHandle& block);

  //! Returns the block allocation size of this block manager.
  idx_t GetBlockAllocSize() const { return block_alloc_size.GetIndex(); }
  //! Returns the block header size including the 8-byte checksum of this block
  //! manager.
  idx_t GetBlockHeaderSize() const {
    if (!block_header_size.IsValid()) {
      return Storage::DEFAULT_BLOCK_HEADER_SIZE;
    }
    return block_header_size.GetIndex();
  }
  //! Returns the size of the block that is available for usage.
  idx_t GetBlockSize() const {
    return block_alloc_size.GetIndex() - block_header_size.GetIndex();
  }

 public:
  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }

 protected:
  //! A flag to be flipped in the destructor of the subclass, which is called
  //! first. Relevant for some Windows edge cases.
  bool in_destruction = false;

 private:
  //! The lock for the set of blocks
  absl::Mutex blocks_lock;
  //! A mapping of block id -> BlockHandle
  irs::containers::NodeHashMap<block_id_t, std::weak_ptr<BlockHandle>> blocks;
  //! The allocation size of blocks managed by this block manager. Defaults to
  //! DEFAULT_BLOCK_ALLOC_SIZE for in-memory block managers. Default to
  //! default_block_alloc_size for file-backed block managers. This is NOT the
  //! actual memory available on a block (block_size).
  optional_idx block_alloc_size;
  //! The size of the block headers (including checksum) in this block manager.
  //! Defaults to DEFAULT_BLOCK_HEADER_SIZE for in-memory block managers.
  optional_idx block_header_size;
};

}  // namespace duckdb
