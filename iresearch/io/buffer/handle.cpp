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

#include "iresearch/io/buffer/handle.hpp"

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/block_manager.hpp"
#include "iresearch/io/buffer/manager.hpp"

namespace duckdb {

BufferHandle::BufferHandle(std::shared_ptr<BlockHandle> handle_p,
                           optional_ptr<FileBuffer> node_p)
  : memory(handle_p ? &handle_p->GetMemory() : nullptr),
    handle(std::move(handle_p)),
    node(node_p) {}

std::shared_ptr<BlockHandle> BufferHandle::GetBlockHandle() const {
  if (handle || !memory) {
    return handle;
  }
  return memory->GetOwner();
}

void BufferHandle::Destroy() {
  if (!memory || !IsValid()) {
    return;
  }
  memory->GetBufferManager().Unpin(*memory);
  memory = nullptr;
  handle.reset();
  node = nullptr;
}

FileBuffer& BufferHandle::GetFileBuffer() {
  D_ASSERT(node);
  return *node;
}

}  // namespace duckdb
