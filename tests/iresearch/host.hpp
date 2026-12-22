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

#pragma once

#include <cstdint>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/local_file_system.hpp>
#include <iresearch/common/memory_file_system.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/storage/block_allocator.hpp>
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/storage/shared_object_cache.hpp>
#include <iresearch/storage/standard_buffer_manager.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "store/simulated_object_store.hpp"

namespace tests {

struct HostOptions {
  uint64_t memory =
    duckdb::FileSystem::GetAvailableMemory().GetIndex() / 10 * 8;
  uint32_t threads = std::thread::hardware_concurrency();
  std::string temp_directory;
};

class Host {
 public:
  static Host& Get();
  static void Stop() noexcept;

  explicit Host(const HostOptions& options = {});
  Host(const Host&) = delete;
  Host& operator=(const Host&) = delete;
  ~Host();

  duckdb::FileSystem& Files(std::string_view path) noexcept;
  duckdb::LocalFileSystem& LocalFiles() noexcept { return _local; }
  duckdb::MemoryFileSystem& MemoryFiles() noexcept { return _memory; }
  irs::SimulatedObjectStore& Store() noexcept { return _store; }
  duckdb::BufferPool& Pool() noexcept { return *_pool; }
  duckdb::BufferManager& Buffers() noexcept { return _buffers; }
  duckdb::TaskScheduler& Scheduler() noexcept { return _scheduler; }
  duckdb::ExternalFileCache& FileCache() noexcept { return _file_cache; }
  duckdb::ObjectCache& Objects() noexcept { return _objects; }
  duckdb::SharedObjectCache& SharedObjects() noexcept {
    return _shared_objects;
  }

 private:
  duckdb::LocalFileSystem _local;
  duckdb::MemoryFileSystem _memory;
  duckdb::BlockAllocator _allocator;
  std::shared_ptr<duckdb::BufferPool> _pool;
  duckdb::StandardBufferManager _buffers;
  duckdb::TaskScheduler _scheduler;
  duckdb::ExternalFileCache _file_cache;
  irs::SimulatedObjectStore _store;
  duckdb::ObjectCache _objects;
  duckdb::SharedObjectCache _shared_objects;
};

}  // namespace tests
