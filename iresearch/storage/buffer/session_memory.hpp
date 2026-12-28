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

#include "iresearch/common/allocator.hpp"
#include "iresearch/storage/buffer/memory_budget.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {

struct SessionMemory {
  explicit SessionMemory(SharedBudget& root)
    : budget(root, SharedBudget::kUnlimited) {}
  ~SessionMemory() { SDB_ASSERT(!budget.Used()); }

  SharedBudget budget;
  Allocator allocator{&budget};
  Allocator sort_allocator{&budget, MemoryTag::ORDER_BY};
  TemporaryMemoryLevel temporary{budget};
  std::atomic<idx_t> held_dictionaries{0};
};

}  // namespace duckdb
