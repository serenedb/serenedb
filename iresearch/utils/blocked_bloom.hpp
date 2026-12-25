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

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/utils/shared.hpp"

namespace irs::bloom {

inline constexpr size_t kBlockBits = 64;
inline constexpr size_t kBitsPerHash = 4;
inline constexpr size_t kMinBlocks = 64;
inline constexpr size_t kMaxBlocks = size_t{1} << 26;

constexpr size_t BitsPerKey(size_t keys) noexcept {
  constexpr size_t kChoices[] = {24, 16, 12};
  constexpr size_t kCacheBytes[] = {size_t{1} << 20, size_t{32} << 20};
  for (const auto bytes : kCacheBytes) {
    for (const auto bits : kChoices) {
      if (keys <= bytes * 8 / bits) {
        return bits;
      }
    }
  }
  return kChoices[0];
}

constexpr size_t HalvingUnit(size_t blocks) noexcept {
  const auto width = std::bit_width(blocks);
  const auto kept = std::bit_width(kMinBlocks);
  return size_t{1} << (width > kept ? width - kept : 0);
}

constexpr size_t BlocksFor(size_t keys) noexcept {
  if (keys >= kMaxBlocks * kBlockBits) {
    return kMaxBlocks;
  }
  const auto bits = keys * BitsPerKey(keys);
  const auto blocks =
    std::max((bits + kBlockBits - 1) / kBlockBits, kMinBlocks);
  const auto unit = HalvingUnit(blocks);
  return std::min((blocks + unit - 1) / unit * unit, kMaxBlocks);
}

constexpr size_t BlocksWithin(size_t bytes) noexcept {
  const auto blocks = std::max(bytes / sizeof(uint64_t), kMinBlocks);
  const auto unit = HalvingUnit(blocks);
  return blocks / unit * unit;
}

IRS_FORCE_INLINE constexpr uint32_t BlockOf(uint64_t hash,
                                            uint32_t blocks) noexcept {
  return static_cast<uint32_t>((((hash >> 4) & 0xFFFFFFFF) * blocks) >> 32);
}

IRS_FORCE_INLINE constexpr uint64_t BitsOf(uint64_t hash) noexcept {
  constexpr uint64_t kPosition = kBlockBits - 1;
  return (uint64_t{1} << (hash & kPosition)) |
         (uint64_t{1} << ((hash >> 6) & kPosition)) |
         (uint64_t{1} << ((hash >> 48) & kPosition)) |
         (uint64_t{1} << ((hash >> 54) & kPosition));
}

IRS_FORCE_INLINE bool Contains(std::span<const uint64_t> blocks,
                               uint64_t hash) noexcept {
  const auto bits = BitsOf(hash);
  const auto count = static_cast<uint32_t>(blocks.size());
  return (blocks[BlockOf(hash, count)] & bits) == bits;
}

void Insert(std::span<uint64_t> blocks, const uint64_t* hashes,
            const uint32_t* rows, size_t count) noexcept;

size_t Lookup(std::span<const uint64_t> blocks, const uint64_t* hashes,
              const uint32_t* rows, size_t count, uint32_t* out) noexcept;

void Halve(std::span<uint64_t> blocks) noexcept;

double Density(std::span<const uint64_t> blocks) noexcept;

size_t KeysOf(double density, size_t blocks) noexcept;

}  // namespace irs::bloom
