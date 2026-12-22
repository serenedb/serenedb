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

#include "tests/iresearch/host.hpp"

#include <algorithm>
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/serializer/storage_info.hpp"

namespace tests {
namespace {

constexpr uint64_t kFlushThreshold = uint64_t{512} << 20;
constexpr uint32_t kMaxAsyncThreads = 256;

std::unique_ptr<Host> gHost;

}  // namespace

Host& Host::Get() {
  if (!gHost) {
    gHost = std::make_unique<Host>();
  }
  return *gHost;
}

void Host::Stop() noexcept { gHost.reset(); }

Host::Host(const HostOptions& options)
  : _allocator{duckdb::Allocator::DefaultAllocator(), DEFAULT_BLOCK_ALLOC_SIZE,
               options.memory, 0},
    _pool{std::make_shared<duckdb::BufferPool>(
      _allocator, options.memory, kFlushThreshold,
      duckdb::DConstants::INVALID_INDEX)},
    _buffers{*_pool, _local, options.temp_directory},
    _scheduler{_allocator},
    _file_cache{_buffers, _scheduler},
    _store{&_file_cache},
    _objects{duckdb::ObjectCache::DefaultMaxMemory(options.memory), *_pool},
    _shared_objects{_pool} {
  _memory.UseCache(_file_cache);
  _pool->SetObjectCache(&_objects);
  _scheduler.SetThreads(options.threads, 0);
  _scheduler.SetAsyncThreads(std::min(4 * options.threads, kMaxAsyncThreads));
  _scheduler.RelaunchThreads();
}

Host::~Host() {
  _file_cache.StopFetching();
  _memory.Clear();
}

duckdb::FileSystem& Host::Files(std::string_view path) noexcept {
  if (path.starts_with(duckdb::MemoryFileSystem::PREFIX)) {
    return _memory;
  }
  if (path.starts_with(irs::SimulatedObjectStore::kPrefix)) {
    return _store;
  }
  return _local;
}

}  // namespace tests
