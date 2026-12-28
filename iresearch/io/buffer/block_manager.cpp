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

#include "iresearch/io/buffer/block_manager.hpp"

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/manager.hpp"

namespace duckdb {

BlockManager::BlockManager(BufferManager& buffer_manager,
                           const optional_idx block_alloc_size_p,
                           const optional_idx block_header_size_p)
  : buffer_manager(buffer_manager),
    block_alloc_size(block_alloc_size_p),
    block_header_size(block_header_size_p) {}

std::shared_ptr<BlockHandle> BlockManager::RegisterBlock(
  block_id_t block_id, idx_t block_alloc_size) {
  absl::MutexLock lock(blocks_lock);
  // check if the block already exists
  auto entry = blocks.find(block_id);
  if (entry != blocks.end()) {
    // already exists: check if it hasn't expired yet
    auto existing_ptr = entry->second.lock();
    if (existing_ptr) {
      //! it hasn't! return it
      return existing_ptr;
    }
  }
  // create a new block pointer for this block
  auto result = std::make_shared<BlockHandle>(
    *this, block_id, MemoryTag::BASE_TABLE, block_alloc_size);
  result->GetMemory().SetOwner(result);
  // register the block pointer in the set of blocks as a weak pointer
  blocks[block_id] = std::weak_ptr<BlockHandle>(result);
  return result;
}

void BlockManager::UnregisterPersistentBlock(BlockHandle& block) {
  if (in_destruction) {
    return;
  }
  auto id = block.BlockId();
  D_ASSERT(id < MAXIMUM_BLOCK);
  absl::MutexLock lock(blocks_lock);
  // on-disk block: erase from list of blocks in manager
  blocks.erase(id);
}

}  // namespace duckdb
