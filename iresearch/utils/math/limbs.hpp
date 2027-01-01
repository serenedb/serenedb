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

#include <absl/numeric/int128.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/interrupt_budget.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::limbs {

template<typename Step>
IRS_FORCE_INLINE uint64_t WithCarry(size_t size, uint64_t first, Step&& step) {
  unsigned long long carry = first;
  size_t i = 0;
  const auto run = [&]<size_t N> IRS_FORCE_INLINE {
#pragma clang loop unroll(full)
    for (size_t j = 0; j != N; ++j) {
      step(i + j, carry);
    }
    i += N;
  };
  for (auto blocks = size / 16; blocks != 0; --blocks) {
    run.template operator()<16>();
  }
  if (size & 8) {
    run.template operator()<8>();
  }
  if (size & 4) {
    run.template operator()<4>();
  }
  if (size & 2) {
    run.template operator()<2>();
  }
  if (size & 1) {
    run.template operator()<1>();
  }
  return carry;
}

size_t Significant(std::span<const uint64_t> number);

enum class RowUse : uint8_t {
  Store,
  Add,
  Subtract,
};

template<RowUse Use, size_t N>
IRS_FORCE_INLINE uint64_t MultiplyLimbs(uint64_t* out, const uint64_t* left,
                                        uint64_t factor, uint64_t carry) {
  std::array<uint64_t, N> lows;
  std::array<uint64_t, N> highs;
#pragma clang loop unroll(full)
  for (size_t i = 0; i != N; ++i) {
    const auto product = absl::uint128{left[i]} * factor;
    lows[i] = absl::Uint128Low64(product);
    highs[i] = absl::Uint128High64(product);
  }
  unsigned long long up = 0;
#pragma clang loop unroll(full)
  for (size_t i = 0; i != N; ++i) {
    lows[i] = __builtin_addcll(lows[i], i == 0 ? carry : highs[i - 1], up, &up);
  }
  carry = highs[N - 1] + up;
  up = 0;
#pragma clang loop unroll(full)
  for (size_t i = 0; i != N; ++i) {
    if constexpr (Use == RowUse::Store) {
      out[i] = lows[i];
    } else if constexpr (Use == RowUse::Add) {
      out[i] = __builtin_addcll(out[i], lows[i], up, &up);
    } else {
      out[i] = __builtin_subcll(out[i], lows[i], up, &up);
    }
  }
  return carry + up;
}

template<size_t N, size_t M>
IRS_FORCE_INLINE std::array<uint64_t, N + M> Multiply(
  std::span<const uint64_t, N> left, std::span<const uint64_t, M> right) {
  std::array<uint64_t, N + M> out;
  out[N] =
    MultiplyLimbs<RowUse::Store, N>(out.data(), left.data(), right[0], 0);
#pragma clang loop unroll(full)
  for (size_t row = 1; row != M; ++row) {
    out[N + row] = MultiplyLimbs<RowUse::Add, N>(out.data() + row, left.data(),
                                                 right[row], 0);
  }
  return out;
}

size_t MultiplyRoom(size_t limbs);
void Multiply(uint64_t* out, std::span<const uint64_t> left,
              std::span<const uint64_t> right, std::span<uint64_t> room,
              InterruptBudget& budget);

uint64_t SubtractRow(uint64_t* out, std::span<const uint64_t> left,
                     uint64_t factor);

class Divisor {
 public:
  Divisor(std::span<const uint64_t> value, uint64_t* normalized);

  size_t Size() const { return _limbs.size(); }

  size_t DivideRoom(size_t number) const;
  void Divide(uint64_t* quotient, uint64_t* remainder,
              std::span<const uint64_t> number, std::span<uint64_t> room,
              InterruptBudget& budget) const;

 private:
  std::span<const uint64_t> _limbs;
  uint64_t _reciprocal;
  int _shift;
};

inline constexpr uint64_t kDecimalBase = 10'000'000'000'000'000'000u;
inline constexpr size_t kDecimalDigits = 19;

constexpr size_t DecimalParts(size_t limbs) { return limbs + limbs / 71 + 1; }

class DecimalConverter {
 public:
  explicit DecimalConverter(duckdb::ClientContext* context)
    : _budget{context} {}
  DecimalConverter(const DecimalConverter&) = delete;

  size_t Split(uint64_t* parts, std::span<uint64_t> number);
  size_t Join(uint64_t* out, std::span<const uint64_t> parts);

 private:
  struct Power {
    ScratchVector<uint64_t> value;
    ScratchVector<uint64_t> normalized;
    Divisor divisor;
  };

  const Power& PowerAt(size_t level);
  size_t SplitInto(uint64_t* parts, size_t most, std::span<uint64_t> number,
                   std::span<uint64_t> room);
  size_t JoinInto(uint64_t* out, std::span<const uint64_t> parts,
                  std::span<uint64_t> room);

  InterruptBudget _budget;
  std::vector<Power> _powers;
  ScratchVector<uint64_t> _room;
};

}  // namespace irs::limbs
