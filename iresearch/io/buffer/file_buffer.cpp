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

#include "iresearch/io/buffer/file_buffer.hpp"

#include "iresearch/io/buffer/block_allocator.hpp"
#include "iresearch/io/buffer/block_manager.hpp"
#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

FileBuffer::FileBuffer(BlockAllocator& allocator, FileBufferType type,
                       uint64_t user_size, idx_t block_header_size)
  : allocator(allocator), type(type) {
  Init();
  if (user_size) {
    ResizeInternal(user_size, block_header_size);
  }
}

FileBuffer::FileBuffer(BlockAllocator& allocator, FileBufferType type,
                       BlockManager& block_manager)
  : allocator(allocator), type(type) {
  Init();
  Resize(block_manager);
}

FileBuffer::FileBuffer(BlockAllocator& allocator, FileBufferType type,
                       MemoryMappedFile& handle, uint64_t location,
                       uint64_t user_size, idx_t block_header_size)
  : allocator(allocator), type(type) {
  D_ASSERT(type != FileBufferType::TINY_BUFFER);
  Init();
  internal_size = block_header_size + user_size;
  size = user_size;
  D_ASSERT(!internal_buffer || !owns_internal_buffer);
  internal_buffer = handle.GetDataMutable(location, internal_size);
  buffer = internal_buffer + block_header_size;
  owns_internal_buffer = false;
}

void FileBuffer::Init() {
  buffer = nullptr;
  size = 0;
  internal_buffer = nullptr;
  internal_size = 0;
  owns_internal_buffer = true;
}

FileBuffer::FileBuffer(FileBuffer& source, FileBufferType type_p,
                       idx_t block_header_size)
  : allocator(source.allocator), type(type_p) {
  // take over the structures of the source buffer
  buffer = source.internal_buffer + block_header_size;
  size = source.internal_size - block_header_size;
  internal_buffer = source.internal_buffer;
  internal_size = source.internal_size;
  owns_internal_buffer = source.owns_internal_buffer;

  source.Init();
}

FileBuffer::~FileBuffer() {
  if (!internal_buffer || !owns_internal_buffer) {
    return;
  }
  allocator.FreeData(internal_buffer, internal_size);
}

void FileBuffer::ReallocBuffer(idx_t new_size) {
  if (internal_buffer && !owns_internal_buffer) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Cannot resize a FileBuffer that does not own its internal "
              "buffer (it points into a memory-mapped region)"));
  }
  data_ptr_t new_buffer;
  if (internal_buffer) {
    new_buffer =
      allocator.ReallocateData(internal_buffer, internal_size, new_size);
  } else {
    new_buffer = allocator.AllocateData(new_size);
  }

  SDB_ASSERT(new_buffer);

  internal_buffer = new_buffer;
  internal_size = new_size;
  owns_internal_buffer = true;

  // The caller must update these.
  buffer = nullptr;
  size = 0;
}

FileBuffer::MemoryRequirement FileBuffer::CalculateMemory(
  uint64_t user_size, uint64_t block_header_size) const {
  FileBuffer::MemoryRequirement result;
  if (type == FileBufferType::TINY_BUFFER) {
    // We never do IO on tiny buffers, so there's no need to add a header or
    // sector-align.
    result.header_size = 0;
    result.alloc_size = user_size;
  } else {
    result.header_size = block_header_size;
    result.alloc_size =
      AlignValue<idx_t, Storage::SECTOR_SIZE>(result.header_size + user_size);
  }
  return result;
}

void FileBuffer::ResizeInternal(uint64_t new_size, uint64_t block_header_size) {
  auto req = CalculateMemory(new_size, block_header_size);
  ReallocBuffer(req.alloc_size);

  if (new_size > 0) {
    buffer = internal_buffer + req.header_size;
    size = internal_size - req.header_size;
  }
}

void FileBuffer::Resize(BlockManager& block_manager) {
  ResizeInternal(block_manager.GetBlockSize(),
                 block_manager.GetBlockHeaderSize());
}

void FileBuffer::Read(QueryContext context, FileHandle& handle,
                      uint64_t location) {
  D_ASSERT(type != FileBufferType::TINY_BUFFER);
  D_ASSERT(owns_internal_buffer);
  handle.Read(context, internal_buffer, internal_size, location);
}

void FileBuffer::Write(QueryContext context, FileHandle& handle,
                       const uint64_t location) {
  D_ASSERT(type != FileBufferType::TINY_BUFFER);
  D_ASSERT(owns_internal_buffer);
  handle.Write(context, internal_buffer, internal_size, location);
}

}  // namespace duckdb
