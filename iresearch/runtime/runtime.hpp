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

#include <absl/functional/any_invocable.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/standard_manager.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/io/cache/shared_object_cache.hpp"
#include "iresearch/io/files/memory_file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/files.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

class Runtime {
 public:
  static Runtime& Get() noexcept {
    SDB_ASSERT(gInstance);
    return *gInstance;
  }
  static Runtime* Find() noexcept { return gStarted; }

  explicit Runtime(std::vector<duckdb::ConfigurationOption> settings =
                     duckdb::LibrarySettings(),
                   void (*configure)(duckdb::RuntimeConfig&) = nullptr);
  virtual ~Runtime();

  Runtime(const Runtime&) = delete;
  Runtime& operator=(const Runtime&) = delete;

  duckdb::RuntimeConfig& Config() noexcept { return _config; }
  const duckdb::GlobalObjectCache::Handle& Objects() const noexcept {
    return _objects;
  }
  const duckdb::GlobalObjectCache::Handle& DecodedData() const noexcept {
    return _decoded_data;
  }
  duckdb::FileSystem& Files() noexcept { return _files; }
  duckdb::FileSystem& InternalFiles() noexcept { return _internal_files; }
  duckdb::FileSystem& LocalFiles() noexcept { return _local_files; }
  duckdb::BufferManager& Buffers() noexcept { return _buffers; }
  duckdb::LogManager& Logs() noexcept { return _logs; }
  duckdb::ExternalFileCache& FileCache() noexcept { return _file_cache; }
  duckdb::SharedObjectCache& SharedObjects() noexcept {
    return _shared_objects;
  }
  duckdb::TaskScheduler& Scheduler() noexcept { return _scheduler; }

  void StopScheduler();

  virtual std::shared_ptr<void> CallAt(int64_t ticks,
                                       absl::AnyInvocable<void()> call) {
    return nullptr;
  }

  static void SetThreads(size_t total, size_t external);

 private:
  struct Registration {
    explicit Registration(Runtime& runtime) noexcept {
      SDB_ASSERT(!gInstance);
      gInstance = &runtime;
    }
    ~Registration() { gInstance = nullptr; }
  };

  struct PoolLimits {
    explicit PoolLimits(duckdb::RuntimeConfig& config) {
      duckdb::BufferPool::Get().Open(config);
    }
    ~PoolLimits() { duckdb::BufferPool::Get().Close(); }
  };

  inline static Runtime* gInstance = nullptr;
  inline static Runtime* gStarted = nullptr;

  Registration _registration{*this};
  duckdb::RuntimeConfig _config;
  duckdb::GlobalObjectCache::Scope _object_cache;
  duckdb::GlobalObjectCache::Handle _objects{_object_cache};
  duckdb::GlobalObjectCache::Scope _decoded_cache{
    duckdb::GlobalObjectCache::Content::DecodedData};
  duckdb::GlobalObjectCache::Handle _decoded_data{_decoded_cache};
  duckdb::MemoryFileSystem& _memory_files;
  duckdb::RuntimeFileSystem _files{true};
  duckdb::RuntimeFileSystem _internal_files{false};
  duckdb::RuntimeLocalFileSystem _local_files;
  PoolLimits _pool_limits{_config};
  duckdb::StandardBufferManager _buffers;
  duckdb::LogManager _logs;
  duckdb::ExternalFileCache _file_cache;
  duckdb::SharedObjectCache _shared_objects;
  duckdb::TaskScheduler _scheduler;
};

}  // namespace irs
