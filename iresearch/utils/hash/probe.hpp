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

#include <bit>
#include <cstddef>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

//! The first slot from `start` on, around the end of a table with a power of
//! two of slots, that holds the key or is free
template<typename HoldsOrFree>
IRS_FORCE_INLINE constexpr size_t ProbeSlots(size_t slots, size_t start,
                                             const HoldsOrFree& holds_or_free) {
  SDB_ASSERT(std::has_single_bit(slots));
  auto slot = start & (slots - 1);
  while (!holds_or_free(slot)) {
    slot = (slot + 1) & (slots - 1);
  }
  return slot;
}

}  // namespace irs
