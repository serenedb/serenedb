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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <vector>

#include "iresearch/common/types/vector.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {
namespace distinct {

using Register = uint32_t;

inline constexpr size_t kSketchRegisters = 64;
inline constexpr size_t kPreciseRegisters = 256;

using Sketch = std::array<Register, kSketchRegisters>;

inline constexpr uint32_t kFractionBits = 2;
inline constexpr uint32_t kHistoryBits = 24;
inline constexpr Register kNewest = Register{1} << kHistoryBits;
inline constexpr Register kHistory = kNewest - 1;
inline constexpr uint32_t kForgotten = 31;

inline constexpr uint32_t kTokenHashBits = 26;
inline constexpr uint32_t kTokenZerosBits = 6;

constexpr uint32_t RankBits(size_t registers) noexcept {
  return 64 - kFractionBits -
         static_cast<uint32_t>(std::countr_zero(registers));
}

constexpr uint32_t MaxRank(size_t registers) noexcept {
  return (RankBits(registers) + 1) << kFractionBits;
}

IRS_FORCE_INLINE constexpr Register Aligned(Register seen,
                                            uint32_t highest) noexcept {
  SDB_ASSERT(highest >= seen >> kHistoryBits);
  const auto age = std::min(highest - (seen >> kHistoryBits), kForgotten);
  return (kNewest | (seen & kHistory)) >> age;
}

IRS_FORCE_INLINE constexpr Register Add(Register seen, uint32_t rank) noexcept {
  const auto highest = seen >> kHistoryBits;
  if (rank > highest) {
    return (rank << kHistoryBits) | Aligned(seen, rank);
  }
  const auto age = highest - rank;
  return age - 1 < kHistoryBits ? seen | (kNewest >> age) : seen;
}

IRS_FORCE_INLINE constexpr Register Union(Register lhs, Register rhs) noexcept {
  const auto high = std::max(lhs, rhs);
  const auto low = std::min(lhs, rhs);
  return high | (Aligned(low, high >> kHistoryBits) & kHistory);
}

IRS_FORCE_INLINE constexpr size_t IndexOf(size_t registers,
                                          uint64_t hash) noexcept {
  return (hash >> RankBits(registers)) & (registers - 1);
}

IRS_FORCE_INLINE void Insert(std::span<Register> registers,
                             uint64_t hash) noexcept {
  SDB_ASSERT(std::has_single_bit(registers.size()));
  const auto sentinel = uint64_t{1} << RankBits(registers.size());
  const auto zeros = static_cast<uint32_t>(std::countr_zero(hash | sentinel));
  const auto fraction = static_cast<uint32_t>(hash >> (64 - kFractionBits));
  auto& seen = registers[IndexOf(registers.size(), hash)];
  const auto now = Add(seen, ((zeros << kFractionBits) | fraction) + 1);
  if (now != seen) {
    seen = now;
  }
}

void Insert(std::span<Register> registers, const uint64_t* hashes,
            size_t count) noexcept;
void Insert(std::span<Register> registers, const uint64_t* hashes,
            const uint32_t* rows, size_t count) noexcept;

void Insert(std::span<Register> registers, const duckdb::Vector& hashes);
void Insert(std::span<Register> registers, const duckdb::Vector& hashes,
            const uint32_t* rows, size_t count);
void InsertValid(std::span<Register> registers, const duckdb::Vector& values,
                 const duckdb::Vector& hashes);

void Merge(std::span<Register> into, std::span<const Register> from) noexcept;

std::vector<Register> Reduce(std::span<const Register> registers, size_t size);

bool IsValid(std::span<const Register> registers) noexcept;

double Estimate(std::span<const Register> registers) noexcept;

inline double StandardError(size_t registers) noexcept {
  return 0.3437583867745506 / std::sqrt(static_cast<double>(registers));
}

inline uint64_t UpperBound(std::span<const Register> registers) noexcept {
  return static_cast<uint64_t>(Estimate(registers) *
                               (1 + StandardError(registers.size())));
}

IRS_FORCE_INLINE constexpr uint32_t Token(uint64_t hash) noexcept {
  constexpr auto kLowBits = 64 - kTokenHashBits;
  const auto zeros =
    static_cast<uint32_t>(std::countr_zero(hash | (uint64_t{1} << kLowBits)));
  const auto high = static_cast<uint32_t>(hash >> kLowBits);
  return ((high << kTokenZerosBits) | zeros) + 1;
}

constexpr bool IsToken(uint32_t token) noexcept {
  constexpr uint32_t kZeros = (1U << kTokenZerosBits) - 1;
  return token != 0 && ((token - 1) & kZeros) <= 64 - kTokenHashBits;
}

IRS_FORCE_INLINE constexpr uint64_t TokenHash(uint32_t token) noexcept {
  constexpr auto kLowBits = 64 - kTokenHashBits;
  constexpr auto kLow = (uint64_t{1} << kLowBits) - 1;
  constexpr uint32_t kZeros = (1U << kTokenZerosBits) - 1;
  const auto packed = token - 1;
  const auto high = uint64_t{packed >> kTokenZerosBits} << kLowBits;
  return high | ((uint64_t{1} << (packed & kZeros)) & kLow);
}

}  // namespace distinct

class DistinctCounter final {
 public:
  static constexpr size_t kInlineTokens = 3;
  static constexpr uint32_t kRegisters = distinct::kPreciseRegisters;
  static constexpr uint32_t kMaxTokens = kRegisters / 4 / 4 * 3;

  uint32_t Slots() const noexcept { return _slots; }

  bool HasRegisters() const noexcept { return _slots == kRegisters; }

  std::span<distinct::Register> Registers() noexcept {
    SDB_ASSERT(HasRegisters());
    return {Block(), kRegisters};
  }

  std::span<const distinct::Register> Registers() const noexcept {
    SDB_ASSERT(HasRegisters());
    return {Block(), kRegisters};
  }

  double Estimate() const noexcept {
    return HasRegisters() ? distinct::Estimate(Registers())
                          : static_cast<double>(TokenCount());
  }

  uint32_t TokenCount() const noexcept {
    SDB_ASSERT(!HasRegisters());
    return _slots != 0 ? _words[2]
                       : static_cast<uint32_t>(absl::c_count_if(
                           _words, [](uint32_t word) { return word != 0; }));
  }

  template<typename Visit>
  void VisitTokens(Visit&& visit) const {
    SDB_ASSERT(!HasRegisters());
    const auto tokens = _slots == 0
                          ? std::span<const uint32_t>{_words}
                          : std::span<const uint32_t>{Block(), _slots};
    for (const auto token : tokens) {
      if (token != 0) {
        visit(token);
      }
    }
  }

  IRS_FORCE_INLINE void Prefetch(uint64_t hash) const noexcept {
    if (HasRegisters()) {
      __builtin_prefetch(Block() + distinct::IndexOf(kRegisters, hash), 1);
    } else if (_slots != 0) {
      __builtin_prefetch(Block() + SlotOf(distinct::Token(hash)), 1);
    }
  }

  template<typename Allocate>
  IRS_FORCE_INLINE void Insert(uint64_t hash, Allocate&& allocate) {
    if (HasRegisters()) {
      distinct::Insert(Registers(), hash);
    } else {
      InsertToken(distinct::Token(hash), allocate);
    }
  }

  template<typename Allocate>
  void Insert(const uint64_t* hashes, const uint32_t* rows, size_t count,
              Allocate&& allocate) {
    size_t i = 0;
    for (; i != count && !HasRegisters(); ++i) {
      InsertToken(distinct::Token(hashes[rows ? rows[i] : i]), allocate);
    }
    if (i == count) {
      return;
    }
    if (rows) {
      distinct::Insert(Registers(), hashes, rows + i, count - i);
    } else {
      distinct::Insert(Registers(), hashes + i, count - i);
    }
  }

  template<typename Allocate>
  IRS_FORCE_INLINE void InsertToken(uint32_t token, Allocate&& allocate) {
    SDB_ASSERT(distinct::IsToken(token));
    while (!TryInsertToken(token)) {
      Grow(_slots == 0 ? kFirstTable : _slots * kGrowth, allocate);
    }
  }

  template<typename Allocate>
  void Merge(const DistinctCounter& other, Allocate&& allocate) {
    if (other.HasRegisters()) {
      Merge(other.Registers(), allocate);
    } else {
      other.VisitTokens([&](uint32_t token) { InsertToken(token, allocate); });
    }
  }

  template<typename Allocate>
  void Merge(std::span<const distinct::Register> registers,
             Allocate&& allocate) {
    if (!HasRegisters()) {
      Grow(kRegisters, allocate);
    }
    distinct::Merge(Registers(), registers);
  }

 private:
  static constexpr uint32_t kFirstTable = 16;
  static constexpr uint32_t kGrowth = 4;
  static_assert(kFirstTable * kGrowth * kGrowth == kRegisters);

  uint32_t* Block() const noexcept {
    SDB_ASSERT(_slots != 0);
    uint32_t* block;
    std::memcpy(&block, _words.data(), sizeof(block));
    return block;
  }

  uint32_t SlotOf(uint32_t token) const noexcept {
    return (token >> distinct::kTokenZerosBits) & (_slots - 1);
  }

  bool TryInsertToken(uint32_t token) noexcept {
    if (HasRegisters()) {
      distinct::Insert(Registers(), distinct::TokenHash(token));
      return true;
    }
    if (_slots == 0) {
      for (auto& word : _words) {
        if (word == 0) {
          word = token;
        }
        if (word == token) {
          return true;
        }
      }
      return false;
    }
    auto* const table = Block();
    auto slot = SlotOf(token);
    for (; table[slot] != 0; slot = (slot + 1) & (_slots - 1)) {
      if (table[slot] == token) {
        return true;
      }
    }
    if (_words[2] == _slots / 4 * 3) {
      return false;
    }
    table[slot] = token;
    ++_words[2];
    return true;
  }

  template<typename Allocate>
  IRS_NO_INLINE void Grow(uint32_t slots, Allocate&& allocate) {
    auto* const block = static_cast<uint32_t*>(
      static_cast<void*>(allocate(slots * sizeof(uint32_t))));
    std::fill_n(block, slots, 0);
    DistinctCounter grown;
    std::memcpy(grown._words.data(), &block, sizeof(block));
    grown._slots = slots;
    VisitTokens([&](uint32_t token) {
      [[maybe_unused]] const auto inserted = grown.TryInsertToken(token);
      SDB_ASSERT(inserted);
    });
    *this = grown;
  }

  std::array<uint32_t, kInlineTokens> _words{};
  uint32_t _slots = 0;
};

static_assert(sizeof(DistinctCounter) == 16);

}  // namespace irs
