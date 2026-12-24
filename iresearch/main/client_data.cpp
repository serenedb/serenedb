////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/main/client_data.hpp"

#include <algorithm>
#include <utility>

#include "iresearch/common/opener_file_system.hpp"
#include "iresearch/common/random_engine.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_file_opener.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/prepared_statement_data.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/storage/buffer/block_handle.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {
namespace {

class ClientFileSystem final : public OpenerFileSystem {
 public:
  explicit ClientFileSystem(ClientContext& context) : _context{context} {}

  FileSystem& GetFileSystem() const final {
    return *irs::Runtime::Get().Config().file_system;
  }
  optional_ptr<FileOpener> GetOpener() const final {
    return _context.client_data->file_opener.get();
  }

 private:
  ClientContext& _context;
};

class ClientBufferManager final : public BufferManager {
 public:
  explicit ClientBufferManager(ClientContext& context) : _context{context} {}

  std::shared_ptr<BlockHandle> AllocateTemporaryMemory(MemoryTag tag,
                                                       idx_t block_size,
                                                       bool can_destroy) final {
    return Counted(
      _shared.AllocateTemporaryMemory(tag, block_size, can_destroy));
  }
  std::shared_ptr<BlockHandle> AllocateMemory(MemoryTag tag,
                                              BlockManager* blocks,
                                              bool can_destroy) final {
    return Counted(_shared.AllocateMemory(tag, blocks, can_destroy));
  }
  BufferHandle Allocate(MemoryTag tag, idx_t block_size,
                        bool can_destroy) final {
    return Allocate(_context, tag, block_size, can_destroy);
  }
  BufferHandle Allocate(MemoryTag tag, BlockManager* blocks,
                        bool can_destroy) final {
    return Allocate(_context, tag, blocks, can_destroy);
  }
  BufferHandle Allocate(QueryContext context, MemoryTag tag, idx_t block_size,
                        bool can_destroy) final {
    return Counted(_shared.Allocate(context, tag, block_size, can_destroy));
  }
  BufferHandle Allocate(QueryContext context, MemoryTag tag,
                        BlockManager* blocks, bool can_destroy) final {
    return Counted(_shared.Allocate(context, tag, blocks, can_destroy));
  }
  std::shared_ptr<BlockHandle> RegisterTransientMemory(
    idx_t size, BlockManager& blocks) final {
    auto block = _shared.RegisterTransientMemory(size, blocks);
    Count(size);
    return block;
  }
  std::shared_ptr<BlockHandle> RegisterSmallMemory(idx_t size) final {
    return RegisterSmallMemory(MemoryTag::BASE_TABLE, size);
  }
  std::shared_ptr<BlockHandle> RegisterSmallMemory(MemoryTag tag,
                                                   idx_t size) final {
    auto block = _shared.RegisterSmallMemory(tag, size);
    Count(size);
    return block;
  }
  std::shared_ptr<BlockHandle> RegisterUnloadedMemory(
    idx_t block_size, DestroyBufferUpon destroy_upon,
    const BlockCopyName& copy_name) final {
    return _shared.RegisterUnloadedMemory(block_size, destroy_upon, copy_name);
  }

  BufferHandle Pin(std::shared_ptr<BlockHandle>& block) final {
    return _shared.Pin(_context, block);
  }
  BufferHandle Pin(const QueryContext& context,
                   std::shared_ptr<BlockHandle>& block) final {
    return _shared.Pin(context, block);
  }
  void Prefetch(QueryContext context,
                std::vector<std::shared_ptr<BlockHandle>>& blocks) final {
    _shared.Prefetch(context, blocks);
  }
  void Unpin(BlockMemory& memory) final { _shared.Unpin(memory); }
  BufferHandle LoadClaimed(const QueryContext& context,
                           std::shared_ptr<BlockHandle>& block) final {
    return _shared.LoadClaimed(context, block);
  }
  BlockLoad PrepareLoad(BlockMemory& memory, idx_t block_size) final {
    return _shared.PrepareLoad(memory, block_size);
  }
  BufferHandle CompleteLoad(BlockMemory& memory, BlockLoad load) final {
    return _shared.CompleteLoad(memory, std::move(load));
  }
  void Discard(BlockMemory& memory) final { _shared.Discard(memory); }

  idx_t GetUsedMemory() const final { return _shared.GetUsedMemory(); }
  idx_t GetMaxMemory() const final { return _shared.GetMaxMemory(); }
  idx_t GetUsedSwap() const final { return _shared.GetUsedSwap(); }
  optional_idx GetMaxSwap() const final { return _shared.GetMaxSwap(); }
  idx_t GetBlockAllocSize() const final { return _shared.GetBlockAllocSize(); }
  idx_t GetBlockSize() const final { return _shared.GetBlockSize(); }
  idx_t GetOperatorMemoryLimit() const final {
    const auto limit = _shared.GetOperatorMemoryLimit();
    const auto& own = _context.config.operator_memory_limit;
    return own.IsValid() ? std::min(limit, own.GetIndex()) : limit;
  }
  std::vector<MemoryInformation> GetMemoryUsageInfo() const final {
    return _shared.GetMemoryUsageInfo();
  }
  void SetMemoryLimit(idx_t limit) final { _shared.SetMemoryLimit(limit); }
  void SetSwapLimit(optional_idx limit) final { _shared.SetSwapLimit(limit); }

  Allocator& GetBufferAllocator() final { return _shared.GetBufferAllocator(); }
  BufferPool& GetBufferPool() const final { return _shared.GetBufferPool(); }
  BlockManager& GetTemporaryBlockManager() final {
    return _shared.GetTemporaryBlockManager();
  }
  TemporaryMemoryManager& GetTemporaryMemoryManager() final {
    return _shared.GetTemporaryMemoryManager();
  }
  std::unique_ptr<FileBuffer> ConstructManagedBuffer(
    idx_t size, idx_t block_header_size, std::unique_ptr<FileBuffer>&& source,
    FileBufferType type) final {
    return _shared.ConstructManagedBuffer(size, block_header_size,
                                          std::move(source), type);
  }

  std::vector<TemporaryFileInformation> GetTemporaryFiles() final {
    return _shared.GetTemporaryFiles();
  }
  std::string GetTemporaryDirectory() const final {
    return _shared.GetTemporaryDirectory();
  }
  void SetTemporaryDirectory(const std::string& directory) final {
    _shared.SetTemporaryDirectory(directory);
  }
  bool HasTemporaryDirectory() const final {
    return _shared.HasTemporaryDirectory();
  }
  void WriteTemporaryBuffer(QueryContext context, MemoryTag tag,
                            block_id_t block, FileBuffer& buffer,
                            optional_idx used_size) final {
    _shared.WriteTemporaryBuffer(context, tag, block, buffer, used_size);
  }
  bool TryWriteTemporaryCopy(QueryContext context, MemoryTag tag,
                             block_id_t block, const BlockCopyName& copy_name,
                             FileBuffer& buffer) final {
    return _shared.TryWriteTemporaryCopy(context, tag, block, copy_name,
                                         buffer);
  }
  std::unique_ptr<FileBuffer> ReadTemporaryBuffer(
    QueryContext context, MemoryTag tag, BlockHandle& block,
    std::unique_ptr<FileBuffer> buffer) final {
    return _shared.ReadTemporaryBuffer(context, tag, block, std::move(buffer));
  }
  void DeleteTemporaryFile(BlockMemory& memory) final {
    _shared.DeleteTemporaryFile(memory);
  }

 private:
  void Count(idx_t bytes) const {
    if (bytes != 0) {
      _context.client_data->profiler->TrackTotalMemoryAllocated(bytes);
    }
  }
  std::shared_ptr<BlockHandle> Counted(
    std::shared_ptr<BlockHandle> block) const {
    if (block) {
      Count(block->GetMemory().GetMemoryUsage());
    }
    return block;
  }
  BufferHandle Counted(BufferHandle buffer) const {
    if (const auto& block = buffer.GetBlockHandle()) {
      Count(block->GetMemory().GetMemoryUsage());
    }
    return buffer;
  }

  ClientContext& _context;
  BufferManager& _shared = irs::Runtime::Get().Buffers();
};

}  // namespace

ClientData::ClientData(ClientContext& context)
  : profiler{std::make_shared<QueryProfiler>(context)},
    random_engine{std::make_unique<RandomEngine>()},
    file_opener{std::make_unique<ClientContextFileOpener>(context)},
    client_file_system{std::make_unique<ClientFileSystem>(context)},
    client_buffer_manager{std::make_unique<ClientBufferManager>(context)} {}

ClientData::~ClientData() = default;

ClientData& ClientData::Get(ClientContext& context) {
  return *context.client_data;
}

const ClientData& ClientData::Get(const ClientContext& context) {
  return *context.client_data;
}

RandomEngine& RandomEngine::Get(ClientContext& context) {
  return *context.client_data->random_engine;
}

}  // namespace duckdb
