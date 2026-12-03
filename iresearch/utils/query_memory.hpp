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
#include <optional>
#include <utility>

#include "iresearch/utils/memory_arena.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

enum class ArenaKind : uint8_t {
  Query,
  Plan,
};

template<ArenaKind>
class ArenaMemory {
 public:
  ArenaMemory() : ArenaMemory{gRootBudget} {}
  explicit ArenaMemory(MemoryBudget& parent)
    : _pool{std::in_place, parent}, _arena{*_pool} {}
  explicit ArenaMemory(TrackedAllocator<> account)
    : _pool{std::in_place, account}, _arena{*_pool} {}
  explicit ArenaMemory(MemoryArena& parent) noexcept : _arena{parent.Local()} {}

  ArenaMemory(const ArenaMemory&) = delete;
  ArenaMemory& operator=(const ArenaMemory&) = delete;

  template<typename Base, typename Derived = Base, typename... Args>
  Base* Make(Args&&... args) {
    return _arena.Make<Base, Derived>(std::forward<Args>(args)...);
  }

  MemoryArena& Arena() noexcept { return _arena; }

  MemoryArena Local() noexcept { return _arena.Local(); }

  void Rewind() noexcept { _arena.Rewind(); }

 private:
  std::optional<ChunkPool> _pool;
  MemoryArena _arena;
};

using QueryMemory = ArenaMemory<ArenaKind::Query>;
using PlanMemory = ArenaMemory<ArenaKind::Plan>;

}  // namespace irs
