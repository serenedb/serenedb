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

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/file_buffer.hpp"

namespace duckdb {

class BlockAllocator;
class BlockManager;

class Block : public FileBuffer {
 public:
  Block(BlockAllocator& allocator, const block_id_t id, const idx_t block_size,
        const idx_t block_header_size)
    : FileBuffer(allocator, FileBufferType::BLOCK, block_size,
                 block_header_size),
      id(id) {}
  Block(BlockAllocator& allocator, const block_id_t id,
        BlockManager& block_manager);
  Block(BlockAllocator& allocator, block_id_t id, MemoryMappedFile& handle,
        uint64_t location, idx_t block_size, idx_t block_header_size)
    : FileBuffer(allocator, FileBufferType::BLOCK, handle, location, block_size,
                 block_header_size),
      id(id) {}
  Block(FileBuffer& source, block_id_t id, idx_t block_header_size);

  block_id_t id;
};

}  // namespace duckdb
