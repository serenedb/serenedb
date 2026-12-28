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

#include "iresearch/io/buffer/manager.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "server/execution/async_result.hpp"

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
