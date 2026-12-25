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

#include "iresearch/utils/blocked_bloom.hpp"

#include <array>
#include <atomic>
#include <cmath>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs::bloom {
namespace {

constexpr size_t kBatch = 256;
constexpr size_t kPrefetchBlocks = (size_t{1} << 20) / sizeof(uint64_t);

struct Batch {
  std::array<uint64_t, kBatch> hashes;
  std::array<uint64_t, kBatch> bits;
  std::array<uint32_t, kBatch> at;

  IRS_FORCE_INLINE void Fill(size_t block_count, const uint64_t* source,
                             const uint32_t* rows, size_t first,
                             size_t size) noexcept {
    SDB_ASSERT(block_count <= kMaxBlocks);
    const auto blocks = static_cast<uint32_t>(block_count);
    const auto* from = source + first;
    if (rows) {
      for (size_t i = 0; i != size; ++i) {
        hashes[i] = source[rows[first + i]];
      }
      from = hashes.data();
    }
    for (size_t i = 0; i != size; ++i) {
      at[i] = BlockOf(from[i], blocks);
    }
    for (size_t i = 0; i != size; ++i) {
      bits[i] = BitsOf(from[i]);
    }
  }
};

}  // namespace

void Insert(std::span<uint64_t> blocks, const uint64_t* hashes,
            const uint32_t* rows, size_t count) noexcept {
  Batch batch;
  for (size_t first = 0; first < count; first += kBatch) {
    const auto size = std::min(kBatch, count - first);
    batch.Fill(blocks.size(), hashes, rows, first, size);
    if (blocks.size() >= kPrefetchBlocks) {
      for (size_t i = 0; i != size; ++i) {
        __builtin_prefetch(&blocks[batch.at[i]], 1);
      }
    }
    for (size_t i = 0; i != size; ++i) {
      std::atomic_ref block{blocks[batch.at[i]]};
      const auto bits = batch.bits[i];
      if ((block.load(std::memory_order_relaxed) & bits) != bits) {
        block.fetch_or(bits, std::memory_order_relaxed);
      }
    }
  }
}

size_t Lookup(std::span<const uint64_t> blocks, const uint64_t* hashes,
              const uint32_t* rows, size_t count, uint32_t* out) noexcept {
  constexpr auto kLanes = simd::kLanes<simd::U64x8>;
  Batch batch;
  std::array<uint64_t, kBatch> words;
  size_t found = 0;
  for (size_t first = 0; first < count; first += kBatch) {
    const auto size = std::min(kBatch, count - first);
    batch.Fill(blocks.size(), hashes, rows, first, size);
    for (size_t i = 0; i != size; ++i) {
      words[i] = blocks[batch.at[i]];
    }
    size_t i = 0;
    for (; size - i >= kLanes; i += kLanes) {
      const auto bits = simd::Load<simd::U64x8>(batch.bits.data() + i);
      const auto present = simd::Load<simd::U64x8>(words.data() + i) & bits;
      const auto positions =
        simd::Iota<simd::U32x8>() + static_cast<uint32_t>(first + i);
      found +=
        CompressStore(out + found, positions, simd::MoveMask(present == bits));
    }
    for (; i != size; ++i) {
      out[found] = static_cast<uint32_t>(first + i);
      found += (words[i] & batch.bits[i]) == batch.bits[i];
    }
  }
  return found;
}

void Halve(std::span<uint64_t> blocks) noexcept {
  SDB_ASSERT(blocks.size() % 2 == 0);
  for (size_t i = 0; i != blocks.size() / 2; ++i) {
    blocks[i] = blocks[2 * i] | blocks[2 * i + 1];
  }
}

double Density(std::span<const uint64_t> blocks) noexcept {
  size_t bits = 0;
  for (const auto block : blocks) {
    bits += static_cast<size_t>(std::popcount(block));
  }
  return static_cast<double>(bits) /
         static_cast<double>(blocks.size() * kBlockBits);
}

size_t KeysOf(double density, size_t blocks) noexcept {
  constexpr double kFreeAfterKey = 63.0 * 63 * 63 * 63 / (64.0 * 64 * 64 * 64);
  constexpr double kFull = 1 - 0x1p-20;
  const auto per_block =
    -std::log1p(-std::min(density, kFull)) / (1 - kFreeAfterKey);
  return static_cast<size_t>(
    std::ceil(per_block * static_cast<double>(blocks)));
}

}  // namespace irs::bloom
