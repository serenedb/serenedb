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

#include "iresearch/io/buffer/block.hpp"

#include "iresearch/utils/debug/d_assert.hpp"

namespace duckdb {

// Forward declaration.
class BlockManager;

Block::Block(BlockAllocator& allocator, block_id_t id,
             BlockManager& block_manager)
  : FileBuffer(allocator, FileBufferType::BLOCK, block_manager), id(id) {
  D_ASSERT((AllocSize() & (Storage::SECTOR_SIZE - 1)) == 0);
}

Block::Block(FileBuffer& source, block_id_t id, idx_t block_header_size)
  : FileBuffer(source, FileBufferType::BLOCK, block_header_size), id(id) {
  D_ASSERT((AllocSize() & (Storage::SECTOR_SIZE - 1)) == 0);
}

}  // namespace duckdb
