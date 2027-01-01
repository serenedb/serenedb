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

#include <atomic>
#include <cstdint>

#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/allocator.hpp"

namespace duckdb {

struct SessionMemory {
  explicit SessionMemory(BufferPool& pool)
    : budget(pool.Root(), SharedBudget::kUnlimited),
      manager(pool.GetTemporaryMemoryManager()) {
    manager.sessions.fetch_add(1, std::memory_order_relaxed);
  }
  ~SessionMemory() {
    SDB_ASSERT(!budget.Used());
    manager.sessions.fetch_sub(1, std::memory_order_relaxed);
  }

  SharedBudget budget;
  TemporaryMemoryManager& manager;
  Allocator allocator{&budget};
  Allocator sort_allocator{&budget, MemoryTag::ORDER_BY};
  TemporaryMemoryLevel temporary{budget};
  std::atomic<uint64_t> statement{0};
  static constexpr int64_t NOT_SHORT = INT64_MAX;
  mutable std::atomic<int64_t> decoded_data_left{NOT_SHORT};
};

}  // namespace duckdb
