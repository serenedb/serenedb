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

#include <re2/memory.h>

#include <cstddef>

#include "iresearch/utils/tracked.hpp"

namespace irs {

inline re2::MemoryAllocator Re2Memory(TrackedAllocator<> alloc) noexcept {
  return {
    .allocate = [](void* budget, size_t size) -> void* {
      return TrackedAllocator<std::byte>{BudgetRef::FromOpaque(budget)}
        .allocate(size);
    },
    .deallocate =
      [](void* budget, void* p, size_t size) {
        TrackedAllocator<std::byte>{BudgetRef::FromOpaque(budget)}.deallocate(
          static_cast<std::byte*>(p), size);
      },
    .opaque = alloc.Budget().Opaque(),
  };
}

}  // namespace irs
