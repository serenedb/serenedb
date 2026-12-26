//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/session_memory.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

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
  TemporaryMemoryLevel temporary{budget};
};

}  // namespace duckdb
