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

#include <cstring>
#include <duckdb/common/allocator.hpp>
#include <duckdb/storage/arena_allocator.hpp>

#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class StatsArena {
 public:
  StatsArena()
    : _allocator{DuckAllocator(Allocator())},
      _arena{_allocator, kInitialCapacity} {}
  explicit StatsArena(TrackedAllocator<> account)
    : _budget{account},
      _allocator{DuckAllocator(Allocator())},
      _arena{_allocator, kInitialCapacity} {}

  StatsArena(const StatsArena&) = delete;
  StatsArena& operator=(const StatsArena&) = delete;

  byte_type* Allocate(size_t bytes) {
    SDB_ASSERT(bytes >= 1);
    auto* raw = _arena.AllocateAligned(bytes);
    std::memset(raw, 0, bytes);
    return raw;
  }

  TrackedAllocator<> Allocator() noexcept {
    return TrackedAllocator<>{_budget};
  }

 private:
  static constexpr duckdb::idx_t kInitialCapacity = 128;

  LocalBudget _budget;
  duckdb::Allocator _allocator;
  duckdb::ArenaAllocator _arena;
};

}  // namespace irs
