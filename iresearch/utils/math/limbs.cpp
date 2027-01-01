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

#include "iresearch/utils/math/limbs.hpp"

#include <absl/algorithm/container.h>
#include <absl/numeric/int128.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <memory>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/math/transform.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::limbs {
namespace {

constexpr uint64_t kOne = 1;
constexpr size_t kPointProducts = 24;
constexpr size_t kRecursiveDivisorLimbs = 20;
constexpr size_t kTopDivisorLimbs = 64;
constexpr size_t kScaledParts = 32;
constexpr size_t kRecursiveJoinParts = 64;

template<RowUse Use>
IRS_FORCE_INLINE uint64_t MultiplyRow(uint64_t* out,
                                      std::span<const uint64_t> left,
                                      uint64_t factor, uint64_t carry) {
  constexpr size_t kBlock = 4;
  const auto* from = left.data();
  for (auto blocks = left.size() / kBlock; blocks != 0; --blocks) {
    carry = MultiplyLimbs<Use, kBlock>(out, from, factor, carry);
    out += kBlock;
    from += kBlock;
  }
  if (left.size() & 2) {
    carry = MultiplyLimbs<Use, 2>(out, from, factor, carry);
    out += 2;
    from += 2;
  }
  if (left.size() & 1) {
    carry = MultiplyLimbs<Use, 1>(out, from, factor, carry);
  }
  return carry;
}

uint64_t* Take(std::span<uint64_t>& room, size_t size) {
  SDB_ASSERT(size <= room.size());
  auto* const taken = room.data();
  room = room.subspan(size);
  return taken;
}

uint64_t Add(uint64_t* out, const uint64_t* left, const uint64_t* right,
             size_t size) {
  return WithCarry(
    size, 0, [&](size_t i, unsigned long long& carry) IRS_FORCE_INLINE {
      out[i] = __builtin_addcll(left[i], right[i], carry, &carry);
    });
}

uint64_t Subtract(uint64_t* out, const uint64_t* left, const uint64_t* right,
                  size_t size) {
  return WithCarry(
    size, 0, [&](size_t i, unsigned long long& borrow) IRS_FORCE_INLINE {
      out[i] = __builtin_subcll(left[i], right[i], borrow, &borrow);
    });
}

uint64_t AddTo(std::span<uint64_t> number, std::span<const uint64_t> other) {
  auto carry = Add(number.data(), number.data(), other.data(), other.size());
  for (auto i = other.size(); carry != 0 && i != number.size(); ++i) {
    carry = ++number[i] == 0;
  }
  return carry;
}

uint64_t SubtractFrom(std::span<uint64_t> number,
                      std::span<const uint64_t> other) {
  auto borrow =
    Subtract(number.data(), number.data(), other.data(), other.size());
  for (auto i = other.size(); borrow != 0 && i != number.size(); ++i) {
    borrow = number[i]-- == 0;
  }
  return borrow;
}

absl::uint128 TopOf(std::span<const uint64_t> number) {
  return absl::MakeUint128(number.back(), number[number.size() - 2]);
}

bool IsLess(std::span<const uint64_t> left, std::span<const uint64_t> right) {
  SDB_ASSERT(left.size() == right.size());
  for (auto i = left.size(); i-- > 0;) {
    if (left[i] != right[i]) {
      return left[i] < right[i];
    }
  }
  return false;
}

void MultiplyRows(uint64_t* out, std::span<const uint64_t> left,
                  std::span<const uint64_t> right) {
  SDB_ASSERT(!right.empty());
  out[left.size()] = MultiplyRow<RowUse::Store>(out, left, right[0], 0);
  for (size_t row = 1; row != right.size(); ++row) {
    out[left.size() + row] =
      MultiplyRow<RowUse::Add>(out + row, left, right[row], 0);
  }
}

constexpr size_t kLanes = 8;
constexpr size_t kDigitBytes = 6;
constexpr size_t kDigitBits = 8 * kDigitBytes;
constexpr size_t kPackedBytes = kLanes * kDigitBytes;
constexpr size_t kPackedLimbs = kPackedBytes / sizeof(uint64_t);
constexpr size_t kPackedMargin = 4;

using Digits = simd::Vec<double, kLanes>;
using Sums = simd::U64x8;

constexpr size_t DigitVectors(size_t limbs) {
  return math::DivCeil64(limbs, kPackedLimbs);
}

constexpr size_t DigitsRoom(size_t limbs) {
  return (2 * (DigitVectors(limbs) + 1) + 3) * kLanes;
}

IRS_FORCE_INLINE Digits LoadDigits(const char* bytes) {
  constexpr double kShift = 0x1p52;
  constexpr auto kOrder = [] {
    std::array<uint8_t, sizeof(simd::U8x32)> order{};
    for (size_t i = 0; i != order.size(); ++i) {
      const auto byte = i % sizeof(uint64_t);
      const auto digit = i / sizeof(uint64_t) % 2;
      order[i] = static_cast<uint8_t>(
        byte < kDigitBytes ? kDigitBytes * digit + byte : 0x80);
    }
    return std::bit_cast<simd::U8x32>(order);
  }();
  std::array<simd::U8x32, 2> halves;
#pragma clang loop unroll(full)
  for (auto& half : halves) {
    half = simd::Lookup16PerHalf(
      simd::Join(simd::Load<simd::U8x16>(bytes),
                 simd::Load<simd::U8x16>(bytes + 2 * kDigitBytes)),
      kOrder);
    bytes += 4 * kDigitBytes;
  }
  return __builtin_bit_cast(Digits, __builtin_bit_cast(Sums, halves) |
                                      std::bit_cast<uint64_t>(kShift)) -
         kShift;
}

IRS_FORCE_INLINE void StoreDigits(char* bytes, const Sums& digits) {
  constexpr auto kOrder = [] {
    std::array<uint8_t, sizeof(simd::U8x32)> order{};
    for (size_t i = 0; i != order.size(); ++i) {
      const auto byte = i % sizeof(simd::U8x16);
      const auto digit = byte / kDigitBytes;
      order[i] = static_cast<uint8_t>(
        digit < 2 ? sizeof(uint64_t) * digit + byte % kDigitBytes : 0x80);
    }
    return std::bit_cast<simd::U8x32>(order);
  }();
  const auto halves = std::bit_cast<std::array<simd::U8x32, 2>>(digits);
#pragma clang loop unroll(full)
  for (const auto& half : halves) {
    const auto parts = simd::Halves(simd::Lookup16PerHalf(half, kOrder));
    simd::Store(bytes, parts[0]);
    simd::Store(bytes + 2 * kDigitBytes, parts[1]);
    bytes += 4 * kDigitBytes;
  }
}

IRS_FORCE_INLINE void ToDigits(std::span<const uint64_t> number,
                               Digits* __restrict out) {
  const auto* bytes = reinterpret_cast<const char*>(number.data());
  const auto* const end = bytes + number.size_bytes();
  while (end - bytes > ptrdiff_t{kPackedBytes}) {
    *out++ = LoadDigits(bytes);
    bytes += kPackedBytes;
  }
  std::array<char, 2 * kPackedBytes + kPackedMargin> rest{};
  std::memcpy(rest.data(), end - kPackedBytes, kPackedBytes);
  *out = LoadDigits(rest.data() + kPackedBytes - (end - bytes));
}

template<bool IsFirst>
IRS_FORCE_INLINE void AddDigitRows(Sums* __restrict out,
                                   const double* __restrict left, size_t size,
                                   const double* __restrict right) {
  constexpr size_t kChains = 2;
  constexpr double kRound = 0x1.8p52;
  constexpr double kHigh = 0x1.8p100;
  constexpr auto kHighs = kChains * std::bit_cast<uint64_t>(kHigh);
  constexpr auto kZero = kHighs + std::bit_cast<uint64_t>(kRound);
  auto last = Sums{} + kHighs;
  for (size_t i = 0; i <= size; ++i) {
    std::array<Digits, kChains> lows;
    std::array<Digits, kChains> highs;
#pragma clang loop unroll(full)
    for (size_t row = 0; row != kLanes; ++row) {
      const auto digits = simd::Load<Digits>(left + kLanes * i - row);
      const Digits factor = right[row] - Digits{};
      auto& low = lows[row % kChains];
      auto& high = highs[row % kChains];
      if (row < kChains) {
        high = __builtin_elementwise_fma(digits, factor, kHigh - Digits{});
        low = __builtin_elementwise_fma(
          digits, factor, (row == 0 ? kHigh + kRound : kHigh) - high);
      } else {
        const Digits next = __builtin_elementwise_fma(digits, factor, high);
        low += __builtin_elementwise_fma(digits, factor, high - next);
        high = next;
      }
    }
    const Sums high =
      __builtin_bit_cast(Sums, highs[0]) + __builtin_bit_cast(Sums, highs[1]);
    const Sums sum =
      __builtin_bit_cast(Sums, lows[0] + lows[1]) +
      __builtin_shufflevector(last, high, 7, 8, 9, 10, 11, 12, 13, 14) - kZero;
    out[i] = IsFirst || i == size ? sum : out[i] + sum;
    last = high;
  }
}

IRS_FORCE_INLINE void FromDigits(const Sums* __restrict sums, size_t size,
                                 std::span<uint64_t> out) {
  constexpr uint64_t kMask = (uint64_t{1} << kDigitBits) - 1;
  constexpr uint64_t kLent = uint64_t{1} << 14;
  constexpr size_t kOutside = 2;
  auto last = Sums{} + kLent;
  uint32_t carry = 0;
  const auto store = [&](char* bytes) IRS_FORCE_INLINE {
    const Sums sum = *sums++ + (kLent << kDigitBits) - kLent;
    const Sums high = sum >> kDigitBits;
    Sums digits = (sum & kMask) + __builtin_shufflevector(last, high, 7, 8, 9,
                                                          10, 11, 12, 13, 14);
    last = high;
    const uint32_t full = simd::MoveMask(digits == kMask);
    const auto carries =
      full + (uint32_t{simd::MoveMask(digits > kMask)} << 1 | carry);
    carry = carries >> kLanes;
    digits += __builtin_convertvector(
      std::bit_cast<simd::Bools<kLanes>>(static_cast<uint8_t>(carries ^ full)),
      Sums);
    StoreDigits(bytes, digits);
  };
  auto* bytes = reinterpret_cast<char*>(out.data());
  auto* const end = bytes + out.size_bytes();
  for (size_t i = kOutside; i != size; ++i) {
    store(bytes);
    bytes += kPackedBytes;
  }
  std::array<char, kOutside * kPackedBytes + kPackedMargin> rest;
#pragma clang loop unroll(full)
  for (size_t i = 0; i != kOutside; ++i) {
    store(rest.data() + kPackedBytes * i);
  }
  std::memcpy(bytes, rest.data(), end - bytes);
}

void MultiplyDigits(uint64_t* out, std::span<const uint64_t> left,
                    std::span<const uint64_t> right, std::span<uint64_t> room) {
  const auto size = DigitVectors(left.size());
  const auto groups = DigitVectors(right.size());
  void* at = room.data();
  auto space = room.size_bytes();
  auto* const lefts =
    static_cast<Digits*>(std::align(sizeof(Digits), 1, at, space)) + 1;
  auto* const rights = lefts + size + 1;
  auto* const sums = reinterpret_cast<Sums*>(rights + groups);
  SDB_ASSERT(reinterpret_cast<uint64_t*>(sums + size + groups) <=
             room.data() + room.size());
  irs::WithAvx512([&] IRS_FORCE_INLINE {
    lefts[-1] = Digits{};
    lefts[size] = Digits{};
    ToDigits(left, lefts);
    ToDigits(right, rights);
    const auto* const digits = reinterpret_cast<const double*>(lefts);
    const auto* const rows = reinterpret_cast<const double*>(rights);
    AddDigitRows<true>(sums, digits, size, rows);
    for (size_t i = 1; i != groups; ++i) {
      AddDigitRows<false>(sums + i, digits, size, rows + kLanes * i);
    }
    FromDigits(sums, size + groups, {out, left.size() + right.size()});
  });
}

void ShiftLeft(uint64_t* out, std::span<const uint64_t> number, int shift) {
  out[0] = number[0] << shift;
  for (size_t i = 1; i != number.size(); ++i) {
    out[i] = number[i] << shift | number[i - 1] >> 1 >> (63 - shift);
  }
}

void ShiftRight(uint64_t* out, std::span<const uint64_t> number, int shift) {
  const auto last = number.size() - 1;
  for (size_t i = 0; i != last; ++i) {
    out[i] = number[i] >> shift | number[i + 1] << 1 << (63 - shift);
  }
  out[last] = number[last] >> shift;
}

IRS_FORCE_INLINE uint64_t DivideLimb(uint64_t& rest, uint64_t limb,
                                     uint64_t divisor, uint64_t reciprocal) {
  const auto product =
    absl::uint128{reciprocal} * rest + absl::MakeUint128(rest, limb);
  auto quotient = absl::Uint128High64(product) + 1;
  rest = limb - quotient * divisor;
  const bool is_over = rest > absl::Uint128Low64(product);
  quotient -= is_over;
  rest += __builtin_unpredictable(is_over) ? divisor : 0;
  if (rest >= divisor) [[unlikely]] {
    ++quotient;
    rest -= divisor;
  }
  return quotient;
}

IRS_FORCE_INLINE uint64_t DivideLimb(absl::uint128& rest, uint64_t limb,
                                     absl::uint128 divisor,
                                     uint64_t reciprocal) {
  const auto high = absl::Uint128High64(divisor);
  const auto low = absl::Uint128Low64(divisor);
  const auto product =
    absl::uint128{reciprocal} * absl::Uint128High64(rest) + rest;
  auto quotient = absl::Uint128High64(product);
  rest = absl::MakeUint128(absl::Uint128Low64(rest) - quotient * high, limb) -
         absl::uint128{low} * quotient - divisor;
  const bool is_over = absl::Uint128High64(rest) >= absl::Uint128Low64(product);
  quotient += !is_over;
  rest += __builtin_unpredictable(is_over) ? divisor : 0;
  if (rest >= divisor) [[unlikely]] {
    ++quotient;
    rest -= divisor;
  }
  return quotient;
}

uint64_t ReciprocalOf(uint64_t divisor) {
  return absl::Uint128Low64(absl::MakeUint128(~divisor, ~uint64_t{0}) /
                            divisor);
}

uint64_t ReciprocalOf(absl::uint128 divisor) {
  const auto high = absl::Uint128High64(divisor);
  const auto low = absl::Uint128Low64(divisor);
  auto reciprocal = ReciprocalOf(high);
  auto rest = high * reciprocal + low;
  const bool is_over = rest < low;
  const bool is_far_over = is_over & (rest >= high);
  reciprocal -= is_over + is_far_over;
  rest -= (is_over + is_far_over) * high;
  const auto product = absl::uint128{reciprocal} * low;
  rest += absl::Uint128High64(product);
  const bool is_above = rest < absl::Uint128High64(product);
  const bool is_far_above =
    is_above &
    (absl::MakeUint128(rest, absl::Uint128Low64(product)) >= divisor);
  return reciprocal - is_above - is_far_above;
}

constexpr size_t ScaleBegin(size_t count) {
  return (count - 1) * (count + 4) / 2;
}

constexpr auto kScales = [] {
  std::array<uint64_t, ScaleBegin(kScaledParts + 1)> scales{};
  for (size_t count = 1; count <= kScaledParts; ++count) {
    std::array<uint64_t, 2 * kScaledParts> number{};
    number[2 * count - 1] = 1;
    for (size_t i = 1; i != count; ++i) {
      uint64_t rest = 0;
      for (auto j = 2 * count; j-- > 0;) {
        const auto limb = absl::MakeUint128(rest, number[j]);
        number[j] = absl::Uint128Low64(limb / kDecimalBase);
        rest = absl::Uint128Low64(limb % kDecimalBase);
      }
    }
    std::copy_n(number.begin(), count + 1,
                scales.begin() + ScaleBegin(count) + 1);
  }
  return scales;
}();

template<size_t Count>
IRS_FORCE_INLINE void SplitScaled(uint64_t* parts, size_t count,
                                  std::span<const uint64_t> number) {
  constexpr uint64_t kGuard = uint64_t{1} << 62;
  SDB_ASSERT(number.size() == count || number.size() + 1 == count);
  if constexpr (Count != irs::kAnyArity) {
    count = Count;
  }
  const auto* const scale = kScales.data() + ScaleBegin(count);
  std::array<uint64_t, kScaledParts + 3> limbs;
  limbs[0] = 0;
  limbs[1] = kGuard;
  limbs[2] = 0;
  const auto for_each = [&](auto&& step) IRS_FORCE_INLINE {
    if constexpr (Count != irs::kAnyArity) {
#pragma clang loop unroll(full)
      for (size_t i = 0; i != Count - 1; ++i) {
        step(i);
      }
    } else {
      for (size_t i = 0; i != count - 1; ++i) {
        step(i);
      }
    }
  };
  const auto add_row = [&](size_t i) IRS_FORCE_INLINE {
    limbs[i + 3] = MultiplyRow<RowUse::Add>(
      limbs.data(), {scale + count - 1 - i, i + 3}, number[i], 0);
  };
  for_each(add_row);
  if (number.size() == count) {
    add_row(count - 1);
  }
  parts[count - 1] = limbs[count + 1];
  for_each([&](size_t i) IRS_FORCE_INLINE {
    auto* const fraction = limbs.data() + 1 + i;
    parts[count - 2 - i] = MultiplyRow<RowUse::Store>(
      fraction, {fraction, count - i}, kDecimalBase, 0);
  });
}

template<bool IsWhole>
void DivideRows(uint64_t* quotient, std::span<uint64_t> number,
                std::span<const uint64_t> divisor, uint64_t reciprocal,
                InterruptBudget& budget) {
  const auto size = divisor.size();
  const auto digits = number.size() - size;
  budget.Spend(size * digits);
  const auto leading = TopOf(divisor);
  auto rest = TopOf(number);
  for (auto i = digits; i-- > 0;) {
    const auto left_out = IsWhole || i > size - 2 ? 0 : size - 2 - i;
    const auto lower = divisor.first(size - 2).subspan(left_out);
    auto* const at = number.data() + i + left_out;
    auto digit = ~uint64_t{0};
    if (rest == leading) [[unlikely]] {
      if (!IsWhole && !IsLess({at + 1, lower.size()}, lower)) {
        std::fill_n(quotient, i + 1, digit);
        rest = ~absl::uint128{};
        break;
      }
      at[lower.size() + 1] = absl::Uint128Low64(rest);
      SubtractRow(at, divisor.subspan(left_out), digit);
      rest = TopOf({at, lower.size() + 2});
    } else {
      digit = DivideLimb(rest, at[lower.size()], leading, reciprocal);
      const auto borrow = SubtractRow(at, lower, digit);
      const bool is_over = rest < borrow;
      rest -= borrow;
      if (is_over) [[unlikely]] {
        --digit;
        rest += leading + Add(at, at, lower.data(), lower.size());
      }
    }
    quotient[i] = digit;
  }
  number[size - 1] = absl::Uint128High64(rest);
  number[size - 2] = absl::Uint128Low64(rest);
  absl::c_fill(number.subspan(size), 0);
}

void DividePart(uint64_t* quotient, std::span<uint64_t> number,
                std::span<const uint64_t> divisor, uint64_t reciprocal,
                std::span<uint64_t> room, InterruptBudget& budget) {
  const auto size = divisor.size();
  const auto digits = number.size() - size;
  SDB_ASSERT(digits <= size);
  if (digits < kRecursiveDivisorLimbs) {
    DivideRows<true>(quotient, number, divisor, reciprocal, budget);
    return;
  }
  if (digits == size) {
    const auto low = size / 2;
    DividePart(quotient + low, number.subspan(low), divisor, reciprocal, room,
               budget);
    DividePart(quotient, number.first(size + low), divisor, reciprocal, room,
               budget);
    return;
  }
  const auto rest = size - digits;
  const auto high = divisor.subspan(rest);
  const auto top = number.subspan(rest);
  if (IsLess(top.subspan(digits), high)) {
    DividePart(quotient, top, high, reciprocal, room, budget);
  } else {
    std::fill_n(quotient, digits, ~uint64_t{0});
    SubtractFrom(top.subspan(digits), high);
    AddTo(top, high);
  }
  auto* const product = Take(room, size);
  Multiply(product, divisor.first(rest), {quotient, digits}, room, budget);
  for (auto borrow = SubtractFrom(number, {product, size}); borrow != 0;
       borrow -= AddTo(number, divisor)) {
    SubtractFrom({quotient, digits}, {&kOne, 1});
  }
}

bool DivideTop(uint64_t* quotient, std::span<uint64_t> number,
               std::span<const uint64_t> divisor, uint64_t reciprocal,
               std::span<uint64_t> room, InterruptBudget& budget) {
  constexpr uint64_t kMostLeftOut = 128;
  for (;;) {
    const auto digits = number.size() - divisor.size();
    const auto left_out = divisor.size() - std::min(divisor.size(), digits + 1);
    number = number.subspan(left_out);
    divisor = divisor.subspan(left_out);
    if (!IsLess(number.subspan(digits), divisor)) {
      std::fill_n(quotient, digits, ~uint64_t{0});
      return true;
    }
    if (digits < kTopDivisorLimbs) {
      DivideRows<false>(quotient, number, divisor, reciprocal, budget);
      return number[divisor.size() - 1] >= kMostLeftOut;
    }
    const auto low = digits / 2;
    DividePart(quotient + low, number.subspan(low), divisor, reciprocal, room,
               budget);
    number = number.first(low + divisor.size());
  }
}

}  // namespace

size_t Significant(std::span<const uint64_t> number) {
  auto size = number.size();
  while (size != 0 && number[size - 1] == 0) {
    --size;
  }
  return size;
}

uint64_t SubtractRow(uint64_t* out, std::span<const uint64_t> left,
                     uint64_t factor) {
  return MultiplyRow<RowUse::Subtract>(out, left, factor, 0);
}

size_t MultiplyRoom(size_t limbs) {
  return std::max(DigitsRoom(limbs), Transform{limbs}.Room());
}

void Multiply(uint64_t* out, std::span<const uint64_t> left,
              std::span<const uint64_t> right, std::span<uint64_t> room,
              InterruptBudget& budget) {
  if (left.size() < right.size()) {
    std::swap(left, right);
  }
  const auto products = left.size() * right.size();
  const size_t few_products = irs::HasAvx512() ? 240 : 600;
  if (products < few_products || right.size() < kPackedLimbs) {
    budget.Spend(products);
    MultiplyRows(out, left, right);
    return;
  }
  const Transform transform{left.size() + right.size()};
  if (products < kPointProducts * transform.Work()) {
    budget.Spend(products);
    MultiplyDigits(out, left, right, room);
    return;
  }
  transform.Multiply(out, left, right, room, budget);
}

Divisor::Divisor(std::span<const uint64_t> value, uint64_t* normalized)
  : _limbs{normalized, value.size()}, _shift{std::countl_zero(value.back())} {
  SDB_ASSERT(value.back() != 0);
  ShiftLeft(normalized, value, _shift);
  _reciprocal =
    _limbs.size() == 1 ? ReciprocalOf(_limbs[0]) : ReciprocalOf(TopOf(_limbs));
}

size_t Divisor::DivideRoom(size_t number) const {
  return 2 * (number + 1) + MultiplyRoom(number + 1);
}

void Divisor::Divide(uint64_t* quotient, uint64_t* remainder,
                     std::span<const uint64_t> number, std::span<uint64_t> room,
                     InterruptBudget& budget) const {
  const auto size = _limbs.size();
  SDB_ASSERT(number.size() >= size);
  const std::span<uint64_t> rest{Take(room, number.size() + 1),
                                 number.size() + 1};
  const auto normalize = [&] {
    ShiftLeft(rest.data(), number, _shift);
    rest.back() = number.back() >> 1 >> (63 - _shift);
  };
  normalize();
  if (size == 1) {
    auto left = rest.back();
    for (auto i = number.size(); i-- > 0;) {
      quotient[i] = DivideLimb(left, rest[i], _limbs[0], _reciprocal);
    }
    if (remainder) {
      *remainder = left >> _shift;
    }
    return;
  }
  const auto quotient_size = number.size() - size + 1;
  auto left = quotient_size;
  if (rest.back() == 0 && IsLess(rest.subspan(left - 1, size), _limbs)) {
    quotient[--left] = 0;
  }
  while (left != 0) {
    const auto digits = (left - 1) % size + 1;
    left -= digits;
    const auto part = rest.subspan(left, size + digits);
    if (left != 0 || remainder) {
      DividePart(quotient + left, part, _limbs, _reciprocal, room, budget);
    } else if (!DivideTop(quotient, part, _limbs, _reciprocal, room, budget)) {
      const std::span<uint64_t> product{Take(room, rest.size()), rest.size()};
      Multiply(product.data(), {quotient, quotient_size}, _limbs, room, budget);
      normalize();
      if (IsLess(rest, product)) {
        SubtractFrom({quotient, quotient_size}, {&kOne, 1});
      }
    }
  }
  if (remainder) {
    ShiftRight(remainder, rest.first(size), _shift);
  }
}

const DecimalConverter::Power& DecimalConverter::PowerAt(size_t level) {
  while (_powers.size() <= level) {
    ScratchVector<uint64_t> value;
    if (_powers.empty()) {
      value.push_back(kDecimalBase);
    } else {
      const std::span<const uint64_t> last{_powers.back().value};
      ScratchVector<uint64_t> room(MultiplyRoom(2 * last.size()));
      value.resize(2 * last.size());
      Multiply(value.data(), last, last, room, _budget);
      value.resize(Significant(value));
    }
    ScratchVector<uint64_t> normalized(value.size());
    const Divisor divisor{value, normalized.data()};
    _powers.emplace_back(std::move(value), std::move(normalized), divisor);
  }
  return _powers[level];
}

size_t DecimalConverter::SplitInto(uint64_t* parts, size_t most,
                                   std::span<uint64_t> number,
                                   std::span<uint64_t> room) {
  number = number.first(Significant(number));
  if (number.empty()) {
    return 0;
  }
  constexpr uint64_t kPartsPerBit = 0x40E'54E8'8D5D'0D40;
  const uint64_t bits = 64 * number.size() - std::countl_zero(number.back());
  const auto count = std::min<size_t>(
    most, absl::Uint128High64(absl::uint128{kPartsPerBit} * bits) + 1);
  if (count <= kScaledParts) {
    using FewParts = irs::ArityAxis<8, 3>;
    _budget.Spend(count * count);
    irs::Resolve<FewParts>(count, [&]<size_t Count> IRS_FORCE_INLINE {
      SplitScaled<Count>(parts, count, number);
    });
    return count - (parts[count - 1] == 0);
  }
  const auto level = static_cast<size_t>(std::bit_width(count - 1)) - 1;
  const auto low = size_t{1} << level;
  const auto& divisor = PowerAt(level).divisor;
  const auto quotient_size = number.size() - divisor.Size() + 1;
  const std::span<uint64_t> quotient{Take(room, quotient_size), quotient_size};
  const std::span<uint64_t> rest{Take(room, divisor.Size()), divisor.Size()};
  divisor.Divide(quotient.data(), rest.data(), number, room, _budget);
  std::fill(parts + SplitInto(parts, low, rest, room), parts + low, 0);
  return low + SplitInto(parts + low, count - low, quotient, room);
}

size_t DecimalConverter::Split(uint64_t* parts, std::span<uint64_t> number) {
  const auto size = number.size();
  const auto room =
    size < kScaledParts ? 0 : 4 * size + 64 + MultiplyRoom(size);
  return SplitInto(parts, DecimalParts(size), number,
                   {RoomFor(_room, room), room});
}

size_t DecimalConverter::JoinInto(uint64_t* out,
                                  std::span<const uint64_t> parts,
                                  std::span<uint64_t> room) {
  const auto count = parts.size();
  if (count < kRecursiveJoinParts) {
    _budget.Spend(count * count);
    size_t size = 0;
    for (auto i = count; i-- > 0;) {
      const auto carry =
        MultiplyRow<RowUse::Store>(out, {out, size}, kDecimalBase, parts[i]);
      if (carry != 0) {
        out[size++] = carry;
      }
    }
    return size;
  }
  const auto level = static_cast<size_t>(std::bit_width(count - 1)) - 1;
  const auto low = size_t{1} << level;
  const auto low_size = JoinInto(out, parts.first(low), room);
  auto* const high = Take(room, count - low);
  const auto high_size = JoinInto(high, parts.subspan(low), room);
  if (high_size == 0) {
    return low_size;
  }
  const std::span<const uint64_t> power{PowerAt(level).value};
  const std::span<uint64_t> product{Take(room, high_size + power.size()),
                                    high_size + power.size()};
  Multiply(product.data(), power, {high, high_size}, room, _budget);
  AddTo(product, {out, low_size});
  const auto size = Significant(product);
  SDB_ASSERT(size <= count);
  absl::c_copy(product.first(size), out);
  return size;
}

size_t DecimalConverter::Join(uint64_t* out, std::span<const uint64_t> parts) {
  const auto count = parts.size();
  const auto room =
    count < kRecursiveJoinParts ? 0 : 2 * count + MultiplyRoom(count);
  return JoinInto(out, parts, {RoomFor(_room, room), room});
}

}  // namespace irs::limbs
