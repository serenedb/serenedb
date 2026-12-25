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

#include "iresearch/utils/distinct_sketch.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs::distinct {
namespace {

constexpr double kBias = 0.09119360205952268;
constexpr uint32_t kHistoryZeros = kHistoryBits >> kFractionBits;
constexpr double kEverything = 0x1p62;

uint64_t IgnoredZeros(std::span<const Register> registers) noexcept {
  constexpr uint32_t kVisible = kHistoryBits + (1U << kFractionBits);
  auto lowest = registers.front();
  for (const auto seen : registers) {
    lowest = std::min(lowest, seen);
  }
  const auto rank = lowest >> kHistoryBits;
  if (rank <= kVisible) {
    return 0;
  }
  const auto zeros =
    (rank - kVisible + (1U << kFractionBits) - 1) >> kFractionBits;
  return (uint64_t{1} << zeros) - 1;
}

bool FloorPaysOff(std::span<const Register> registers, size_t count) noexcept {
  return count >= registers.size() / simd::kLanes<simd::U32x8>;
}

uint64_t WeightAbove(uint32_t rank, uint32_t levels) noexcept {
  const auto level =
    std::min(kFractionBits + ((rank + 3) >> kFractionBits), levels);
  return uint64_t{((level - 1) << kFractionBits) - rank} << (levels - level);
}

double Solve(const std::array<uint32_t, 65>& seen, uint32_t lowest,
             uint32_t highest, double unseen) noexcept {
  double total = 0;
  double weighted = 0;
  for (auto level = lowest; level <= highest; ++level) {
    total += seen[level];
    weighted += std::ldexp(seen[level], static_cast<int>(highest - level));
  }
  auto x = weighted / unseen;
  if (lowest == highest) {
    return x;
  }
  x = std::expm1(std::log1p(x) * total / weighted);
  while (true) {
    double share = 1;
    double slope = 0;
    double y = x;
    double expected = seen[highest];
    double change = 0;
    for (auto level = highest; level != lowest;) {
      --level;
      const auto z = 2 / (2 + y);
      share *= z;
      slope = slope * (2 - z) + (1 - z);
      const auto part = seen[level] * share;
      expected += part;
      change += part * slope;
      y *= y + 2;
    }
    const auto actual = unseen * x;
    const auto next = x * (1 + (expected - actual) / (change + actual));
    if (expected <= actual || next <= x) {
      return x;
    }
    x = next;
  }
}

}  // namespace

void Insert(std::span<Register> registers, const uint64_t* hashes,
            size_t count) noexcept {
  size_t i = 0;
  if (FloorPaysOff(registers, count)) {
    if (const auto ignored = IgnoredZeros(registers); ignored != 0) {
      constexpr auto kLanes = simd::kLanes<simd::U64x8>;
      for (; count - i >= kLanes; i += kLanes) {
        const auto low = simd::Load<simd::U64x8>(hashes + i) & ignored;
        for (uint32_t kept = simd::MoveMask(low == 0); kept != 0;
             kept &= kept - 1) {
          Insert(registers, hashes[i + std::countr_zero(kept)]);
        }
      }
    }
  }
  for (; i != count; ++i) {
    Insert(registers, hashes[i]);
  }
}

void Insert(std::span<Register> registers, const uint64_t* hashes,
            const uint32_t* rows, size_t count) noexcept {
  const auto ignored =
    FloorPaysOff(registers, count) ? IgnoredZeros(registers) : 0;
  for (size_t i = 0; i != count; ++i) {
    const auto hash = hashes[rows[i]];
    if ((hash & ignored) == 0) {
      Insert(registers, hash);
    }
  }
}

void Insert(std::span<Register> registers, const duckdb::Vector& hashes) {
  const auto* data = duckdb::FlatVector::GetData<duckdb::hash_t>(hashes);
  if (hashes.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
    if (hashes.size() != 0) {
      Insert(registers, *data);
    }
    return;
  }
  SDB_ASSERT(hashes.GetVectorType() == duckdb::VectorType::FLAT_VECTOR);
  Insert(registers, data, hashes.size());
}

void Insert(std::span<Register> registers, const duckdb::Vector& hashes,
            const uint32_t* rows, size_t count) {
  const auto* data = duckdb::FlatVector::GetData<duckdb::hash_t>(hashes);
  if (hashes.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
    if (count != 0) {
      Insert(registers, *data);
    }
    return;
  }
  SDB_ASSERT(hashes.GetVectorType() == duckdb::VectorType::FLAT_VECTOR);
  Insert(registers, data, rows, count);
}

void InsertValid(std::span<Register> registers, const duckdb::Vector& values,
                 const duckdb::Vector& hashes) {
  const auto validity = values.Validity();
  if (validity.CannotHaveNull()) {
    Insert(registers, hashes);
    return;
  }
  std::array<duckdb::sel_t, STANDARD_VECTOR_SIZE> rows;
  for (duckdb::idx_t first = 0; first < hashes.size(); first += rows.size()) {
    const auto count =
      std::min<duckdb::idx_t>(hashes.size() - first, rows.size());
    const auto valid = validity.ValidRows(first, count, rows.data());
    Insert(registers, hashes, rows.data(), valid);
  }
}

void Merge(std::span<Register> into, std::span<const Register> from) noexcept {
  SDB_ASSERT(into.size() == from.size());
  auto* const IRS_RESTRICT to = into.data();
  const auto* const IRS_RESTRICT other = from.data();
  for (size_t i = 0; i != into.size(); ++i) {
    to[i] = Union(to[i], other[i]);
  }
}

std::vector<Register> Reduce(std::span<const Register> registers, size_t size) {
  SDB_ASSERT(std::has_single_bit(size) && size <= registers.size());
  if (size == registers.size()) {
    return {registers.begin(), registers.end()};
  }
  const auto dropped =
    static_cast<uint32_t>(std::countr_zero(registers.size() / size));
  const auto capped = (RankBits(registers.size()) << kFractionBits) + 1;
  std::vector<Register> reduced(size);
  for (size_t i = 0; i != registers.size(); ++i) {
    auto seen = registers[i];
    if (const auto highest = seen >> kHistoryBits; highest >= capped) {
      const auto low = static_cast<uint32_t>(i & ((size_t{1} << dropped) - 1));
      const auto raised =
        static_cast<uint32_t>(std::countr_zero(low | (1U << dropped)))
        << kFractionBits;
      const auto older = (Register{1} << (kHistoryBits + capped - highest)) - 1;
      seen = (seen & ~older) + (raised << kHistoryBits) +
             ((seen & older) >> std::min(raised, kForgotten));
    }
    auto& target = reduced[i >> dropped];
    target = Union(target, seen);
  }
  return reduced;
}

bool IsValid(std::span<const Register> registers) noexcept {
  const auto max = MaxRank(registers.size());
  return absl::c_all_of(registers, [&](Register seen) {
    const auto highest = seen >> kHistoryBits;
    return seen == 0 || (highest != 0 && highest <= max);
  });
}

double Estimate(std::span<const Register> registers) noexcept {
  const auto rank_bits = RankBits(registers.size());
  const auto levels = rank_bits + kFractionBits;
  std::array<uint32_t, 64 + kHistoryZeros> by_zeros{};
  uint64_t unseen = 0;
  for (const auto seen : registers) {
    const auto highest = seen >> kHistoryBits;
    unseen += WeightAbove(
      std::max(highest, kHistoryBits + 1) - (kHistoryBits + 1), levels);
    if (seen == 0) {
      continue;
    }
    const auto value = highest - 1;
    auto ranks = (kNewest | (seen & kHistory))
                 << (value & ((1U << kFractionBits) - 1));
    ranks = (ranks & 0x55555555) + ((ranks >> 1) & 0x55555555);
    ranks = (ranks & 0x33333333) + ((ranks >> 2) & 0x33333333);
    auto* const counts = by_zeros.data() + (value >> kFractionBits);
    for (uint32_t i = 0; i <= kHistoryZeros; ++i) {
      counts[i] += (ranks >> (i << kFractionBits)) & 0xF;
    }
  }
  std::array<uint32_t, 65> by_level{};
  uint32_t lowest = levels;
  uint32_t highest = 0;
  for (uint32_t zeros = 0; zeros <= rank_bits; ++zeros) {
    const auto count = by_zeros[zeros + kHistoryZeros];
    if (count == 0) {
      continue;
    }
    const auto level = std::min(kFractionBits + 1 + zeros, levels);
    by_level[level] += count;
    unseen -= uint64_t{count} << (levels - level);
    lowest = std::min(lowest, level);
    highest = std::max(highest, level);
  }
  if (highest == 0) {
    return 0;
  }
  if (unseen == 0) {
    return kEverything;
  }
  const auto size = static_cast<double>(registers.size());
  const auto x =
    Solve(by_level, lowest, highest,
          std::ldexp(static_cast<double>(unseen),
                     static_cast<int>(highest) - static_cast<int>(levels)));
  return std::min(kEverything,
                  std::ldexp(size * std::log1p(x), static_cast<int>(highest)) /
                    (1 + kBias / size));
}

}  // namespace irs::distinct
