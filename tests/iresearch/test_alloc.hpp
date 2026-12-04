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
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/no_destructor.h>

#include <cstddef>
#include <cstdint>
#include <duckdb/storage/buffer_manager.hpp>
#include <iresearch/search/detail/column_collector.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/memory_arena.hpp>
#include <iresearch/utils/tracked.hpp>

inline irs::TrackedAllocator<> TestAlloc() {
  static absl::NoDestructor<irs::LocalBudget> budget;
  return irs::TrackedAllocator<>{*budget};
}

struct TestFetcherArena {
  irs::LocalBudget budget{TestAlloc()};
  irs::MemoryArena arena{budget};
};

class TestFetcher : TestFetcherArena, public irs::ColumnArgsFetcher {
 public:
  TestFetcher() : irs::ColumnArgsFetcher{arena} {}
};

inline int64_t TrackedMemory() {
  auto& manager = duckdb::BufferManager::GetBufferManager(
    irs::DuckDBEngine::Instance().instance());
  for (const auto& info : manager.GetMemoryUsageInfo()) {
    if (info.tag == irs::kMemoryTag) {
      return static_cast<int64_t>(info.size);
    }
  }
  return 0;
}

class MemoryLimit {
 public:
  explicit MemoryLimit(size_t headroom)
    : _manager{duckdb::BufferManager::GetBufferManager(
        irs::DuckDBEngine::Instance().instance())},
      _old{_manager.GetMaxMemory()} {
    _manager.SetMemoryLimit(_manager.GetUsedMemory() + headroom);
  }
  ~MemoryLimit() { _manager.SetMemoryLimit(_old); }

 private:
  duckdb::BufferManager& _manager;
  size_t _old;
};
