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

#include "iresearch/storage/buffer_manager.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/async_result.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"

namespace duckdb {

BufferManager& BufferManager::GetBufferManager(ClientContext& context) {
  return *context.buffer_manager;
}

const BufferManager& BufferManager::GetBufferManager(
  const ClientContext& context) {
  return *context.buffer_manager;
}

idx_t BufferManager::GetAllocSize(const idx_t alloc_size) {
  return AlignValue<idx_t, Storage::SECTOR_SIZE>(alloc_size);
}

BufferPool& BufferManager::GetBufferPool() const { return BufferPool::Get(); }

std::shared_ptr<BlockHandle> BufferManager::RegisterSmallMemory(
  const idx_t size) {
  return RegisterSmallMemory(QueryContext(), MemoryTag::BASE_TABLE, size);
}

std::vector<std::unique_ptr<AsyncTask>> BufferManager::CreatePrefetchTasks(
  QueryContext context, std::vector<std::shared_ptr<BlockHandle>>& handles) {
  Prefetch(context, handles);
  return {};
}

}  // namespace duckdb
