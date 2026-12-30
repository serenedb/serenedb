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

#include <absl/hash/stable_hash.h>

#include <bit>
#include <cstddef>
#include <cstdint>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

inline constexpr uint64_t kScatter = 0x9E3779B97F4A7C15;

constexpr int ScatterShift(size_t slots) noexcept {
  SDB_ASSERT(std::has_single_bit(slots) && slots > 1);
  return 64 - std::countr_zero(slots);
}

//! A slot for ids that follow each other or come at random. Numbers with a
//! step, as addresses and times have it, may all fall into a few slots.
IRS_FORCE_INLINE constexpr size_t ScatteredSlot(uint64_t number,
                                                int shift) noexcept {
  return number * kScatter >> shift;
}

IRS_FORCE_INLINE constexpr size_t PlaceOf(uint64_t bits,
                                          size_t places) noexcept {
  return static_cast<size_t>(static_cast<__uint128_t>(bits) * places >> 64);
}

//! Places that keep apart: numbers in a row spread evenly
IRS_FORCE_INLINE constexpr size_t ScatteredPlace(uint64_t number,
                                                 size_t places) noexcept {
  return PlaceOf(number * kScatter, places);
}

//! Places as if drawn at random, each without regard to the others
IRS_FORCE_INLINE inline size_t RandomPlace(uint64_t number,
                                           size_t places) noexcept {
  return PlaceOf(absl::StableHash(number), places);
}

}  // namespace irs
