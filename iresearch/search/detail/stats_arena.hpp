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

#include <cstddef>
#include <cstring>

#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/memory_arena.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class StatsArena {
 public:
  StatsArena() = default;
  explicit StatsArena(TrackedAllocator<> account) : _arena{account} {}

  StatsArena(const StatsArena&) = delete;
  StatsArena& operator=(const StatsArena&) = delete;

  byte_type* Allocate(size_t bytes) {
    SDB_ASSERT(bytes >= 1);
    auto* raw = static_cast<byte_type*>(
      _arena.AllocateAligned(bytes, alignof(std::max_align_t)));
    std::memset(raw, 0, bytes);
    return raw;
  }

  TrackedAllocator<> Allocator() noexcept { return _arena.Account(); }

  MemoryArena& Arena() noexcept { return _arena; }

 private:
  OwnedArena _arena;
};

}  // namespace irs
