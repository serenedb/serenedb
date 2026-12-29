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
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::limbs {

uint64_t SubtractRow(uint64_t* out, std::span<const uint64_t> left,
                     uint64_t factor) {
  uint64_t carry = 0;
  for (size_t i = 0; i != left.size(); ++i) {
    const auto product = absl::uint128{left[i]} * factor + carry;
    carry =
      absl::Uint128High64(product) + (out[i] < absl::Uint128Low64(product));
    out[i] -= absl::Uint128Low64(product);
  }
  return carry;
}

namespace {

constexpr size_t kKaratsubaLimbs = 28;
constexpr size_t kRecursiveDivisorLimbs = 48;
constexpr size_t kRecursiveSplitLimbs = 40;
constexpr size_t kRecursiveJoinParts = 40;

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

uint64_t MultiplyRow(uint64_t* out, std::span<const uint64_t> left,
                     uint64_t factor, uint64_t carry) {
  for (size_t i = 0; i != left.size(); ++i) {
    const auto product = absl::uint128{left[i]} * factor + carry;
    out[i] = absl::Uint128Low64(product);
    carry = absl::Uint128High64(product);
  }
  return carry;
}

template<bool IsFirst>
void MultiplyTwoRows(uint64_t* out, std::span<const uint64_t> left,
                     uint64_t low, uint64_t high) {
  uint64_t first = 0;
  uint64_t second = 0;
  for (size_t i = 0; i != left.size(); ++i) {
    auto product = absl::uint128{left[i]} * low + first;
    if constexpr (!IsFirst) {
      product += out[i];
    }
    const auto next =
      absl::uint128{left[i]} * high + second + absl::Uint128High64(product);
    out[i] = absl::Uint128Low64(product);
    first = absl::Uint128Low64(next);
    second = absl::Uint128High64(next);
  }
  out[left.size()] = first;
  out[left.size() + 1] = second;
}

void MultiplyRows(uint64_t* out, std::span<const uint64_t> left,
                  std::span<const uint64_t> right, InterruptBudget& budget) {
  SDB_ASSERT(!right.empty());
  budget.Spend(left.size() * right.size());
  size_t row = 1;
  if (right.size() % 2 != 0) {
    out[left.size()] = MultiplyRow(out, left, right[0], 0);
  } else {
    MultiplyTwoRows<true>(out, left, right[0], right[1]);
    row = 2;
  }
  for (; row != right.size(); row += 2) {
    MultiplyTwoRows<false>(out + row, left, right[row], right[row + 1]);
  }
}

bool Distance(uint64_t* out, std::span<const uint64_t> left,
              std::span<const uint64_t> right) {
  const auto common = right.size();
  if (Significant(left.subspan(common)) == 0 &&
      IsLess(left.first(common), right)) {
    Subtract(out, right.data(), left.data(), common);
    std::fill(out + common, out + left.size(), 0);
    return true;
  }
  absl::c_copy(left, out);
  SubtractFrom({out, left.size()}, right);
  return false;
}

void MultiplyEqual(uint64_t* out, std::span<const uint64_t> left,
                   std::span<const uint64_t> right, std::span<uint64_t> room,
                   InterruptBudget& budget) {
  const auto size = left.size();
  SDB_ASSERT(right.size() == size);
  if (size < kKaratsubaLimbs) {
    MultiplyRows(out, left, right, budget);
    return;
  }
  const auto low = size - size / 2;
  const bool is_left_less = Distance(out, left.first(low), left.subspan(low));
  const bool is_right_less =
    Distance(out + low, right.first(low), right.subspan(low));
  const std::span<uint64_t> middle{Take(room, 2 * low), 2 * low};
  MultiplyEqual(middle.data(), {out, low}, {out + low, low}, room, budget);
  const std::span<uint64_t> bottom{out, 2 * low};
  MultiplyEqual(bottom.data(), left.first(low), right.first(low), room, budget);
  const std::span<uint64_t> top{out + 2 * low, 2 * size - 2 * low};
  MultiplyEqual(top.data(), left.subspan(low), right.subspan(low), room,
                budget);
  uint64_t carry =
    is_left_less == is_right_less
      ? 0 - Subtract(middle.data(), bottom.data(), middle.data(), middle.size())
      : Add(middle.data(), bottom.data(), middle.data(), middle.size());
  carry += AddTo(middle, top);
  SDB_ASSERT(carry <= 1);
  const std::span<uint64_t> upper{out + low, 2 * size - low};
  AddTo(upper.subspan(middle.size()), {&carry, 1});
  AddTo(upper, middle);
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
  rest += IRS_UNPREDICTABLE(is_over) ? divisor : 0;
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
  rest += IRS_UNPREDICTABLE(is_over) ? divisor : 0;
  if (rest >= divisor) [[unlikely]] {
    ++quotient;
    rest -= divisor;
  }
  return quotient;
}

constexpr uint64_t ReciprocalOf(uint64_t divisor) {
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

constexpr uint64_t kDecimalReciprocal = ReciprocalOf(kDecimalBase);

template<size_t N>
IRS_FORCE_INLINE void TakeDecimalParts(uint64_t* parts,
                                       std::span<uint64_t> number) {
  std::array<uint64_t, N> rests{};
  for (auto i = number.size(); i-- > 0;) {
    auto limb = number[i];
#pragma clang loop unroll(full)
    for (size_t j = 0; j != N; ++j) {
      limb = DivideLimb(rests[j], limb, kDecimalBase, kDecimalReciprocal);
    }
    number[i] = limb;
  }
  absl::c_copy(rests, parts);
}

void DivideRows(uint64_t* quotient, std::span<uint64_t> number,
                std::span<const uint64_t> divisor, uint64_t reciprocal,
                InterruptBudget& budget) {
  const auto size = divisor.size();
  const auto digits = number.size() - size;
  budget.Spend(size * digits);
  const auto leading = TopOf(divisor);
  const auto lower = divisor.first(size - 2);
  auto rest = TopOf(number);
  for (auto i = digits; i-- > 0;) {
    auto* const at = number.data() + i;
    auto digit = ~uint64_t{0};
    if (rest == leading) [[unlikely]] {
      at[size - 1] = absl::Uint128Low64(rest);
      SubtractRow(at, divisor, digit);
      rest = TopOf({at, size});
    } else {
      digit = DivideLimb(rest, at[size - 2], leading, reciprocal);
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

size_t DividePartRoom(size_t divisor) {
  return divisor < kRecursiveDivisorLimbs
           ? 0
           : divisor + MultiplyRoom(divisor / 2, divisor);
}

void DividePart(uint64_t* quotient, std::span<uint64_t> number,
                std::span<const uint64_t> divisor, uint64_t reciprocal,
                std::span<uint64_t> room, InterruptBudget& budget) {
  const auto size = divisor.size();
  const auto digits = number.size() - size;
  SDB_ASSERT(digits <= size);
  if (digits < kRecursiveDivisorLimbs) {
    DivideRows(quotient, number, divisor, reciprocal, budget);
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
  const uint64_t one = 1;
  for (auto borrow = SubtractFrom(number, {product, size}); borrow != 0;
       borrow -= AddTo(number, divisor)) {
    SubtractFrom({quotient, digits}, {&one, 1});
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

size_t MultiplyRoom(size_t left, size_t right) {
  const auto shorter = std::min(left, right);
  return shorter < kKaratsubaLimbs ? 0 : 8 * shorter + 128;
}

void Multiply(uint64_t* out, std::span<const uint64_t> left,
              std::span<const uint64_t> right, std::span<uint64_t> room,
              InterruptBudget& budget) {
  if (left.size() < right.size()) {
    std::swap(left, right);
  }
  const auto part = right.size();
  if (part < kKaratsubaLimbs) {
    MultiplyRows(out, left, right, budget);
    return;
  }
  MultiplyEqual(out, left.first(part), right, room, budget);
  if (left.size() == part) {
    return;
  }
  auto* const product = Take(room, 2 * part);
  for (auto done = part; done != left.size();) {
    const auto next = left.subspan(done, std::min(part, left.size() - done));
    if (next.size() == part) {
      MultiplyEqual(product, next, right, room, budget);
    } else {
      Multiply(product, right, next, room, budget);
    }
    const std::span<uint64_t> upper{out + done + part, next.size()};
    std::copy_n(product + part, next.size(), upper.data());
    const auto carry = Add(out + done, out + done, product, part);
    AddTo(upper, {&carry, 1});
    done += next.size();
  }
}

Divisor::Divisor(std::span<const uint64_t> value, uint64_t* normalized)
  : _limbs{normalized, value.size()}, _shift{std::countl_zero(value.back())} {
  SDB_ASSERT(value.back() != 0);
  ShiftLeft(normalized, value, _shift);
  _reciprocal =
    _limbs.size() == 1 ? ReciprocalOf(_limbs[0]) : ReciprocalOf(TopOf(_limbs));
}

size_t Divisor::DivideRoom(size_t number) const {
  return number + 1 + DividePartRoom(_limbs.size());
}

void Divisor::Divide(uint64_t* quotient, uint64_t* remainder,
                     std::span<const uint64_t> number, std::span<uint64_t> room,
                     InterruptBudget& budget) const {
  const auto size = _limbs.size();
  SDB_ASSERT(number.size() >= size);
  const std::span<uint64_t> rest{Take(room, number.size() + 1),
                                 number.size() + 1};
  ShiftLeft(rest.data(), number, _shift);
  rest.back() = number.back() >> 1 >> (63 - _shift);
  if (size == 1) {
    auto left = rest.back();
    for (auto i = number.size(); i-- > 0;) {
      quotient[i] = DivideLimb(left, rest[i], _limbs[0], _reciprocal);
    }
    *remainder = left >> _shift;
    return;
  }
  for (auto left = number.size() - size + 1; left != 0;) {
    const auto digits = left <= size ? left : (left - 1) % size + 1;
    left -= digits;
    DividePart(quotient + left, rest.subspan(left, size + digits), _limbs,
               _reciprocal, room, budget);
  }
  ShiftRight(remainder, rest.first(size), _shift);
}

const DecimalConverter::Power& DecimalConverter::PowerAt(size_t level) {
  while (_powers.size() <= level) {
    ScratchVector<uint64_t> value;
    if (_powers.empty()) {
      value.push_back(kDecimalBase);
    } else {
      const std::span<const uint64_t> last{_powers.back().value};
      ScratchVector<uint64_t> room(MultiplyRoom(last.size(), last.size()));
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

void DecimalConverter::SplitInto(uint64_t* parts, size_t count,
                                 std::span<uint64_t> number,
                                 std::span<uint64_t> room) {
  number = number.first(Significant(number));
  if (number.size() < kRecursiveSplitLimbs) {
    constexpr size_t kAtOnce = 4;
    _budget.Spend(number.size() * count);
    for (; count >= kAtOnce; count -= kAtOnce) {
      TakeDecimalParts<kAtOnce>(parts, number);
      parts += kAtOnce;
      number = number.first(Significant(number));
    }
    for (; count != 0; --count) {
      TakeDecimalParts<1>(parts++, number);
    }
    return;
  }
  const auto level = static_cast<size_t>(std::bit_width(count - 1)) - 1;
  const auto low = size_t{1} << level;
  const auto& divisor = PowerAt(level).divisor;
  if (number.size() < divisor.Size()) {
    std::fill(parts + low, parts + count, 0);
    SplitInto(parts, low, number, room);
    return;
  }
  const auto quotient_size = number.size() - divisor.Size() + 1;
  const std::span<uint64_t> quotient{Take(room, quotient_size), quotient_size};
  const std::span<uint64_t> rest{Take(room, divisor.Size()), divisor.Size()};
  divisor.Divide(quotient.data(), rest.data(), number, room, _budget);
  SplitInto(parts, low, rest, room);
  SplitInto(parts + low, count - low, quotient, room);
}

void DecimalConverter::Split(uint64_t* parts, size_t count,
                             std::span<uint64_t> number) {
  const auto room =
    number.size() < kRecursiveSplitLimbs ? 0 : 9 * number.size() + 256;
  SplitInto(parts, count, number, {RoomFor(_room, room), room});
}

size_t DecimalConverter::JoinInto(uint64_t* out,
                                  std::span<const uint64_t> parts,
                                  std::span<uint64_t> room) {
  const auto count = parts.size();
  if (count < kRecursiveJoinParts) {
    _budget.Spend(count * count);
    size_t size = 0;
    for (auto i = count; i-- > 0;) {
      const auto carry = MultiplyRow(out, {out, size}, kDecimalBase, parts[i]);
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
  const auto room =
    parts.size() < kRecursiveJoinParts ? 0 : 8 * parts.size() + 256;
  return JoinInto(out, parts, {RoomFor(_room, room), room});
}

}  // namespace irs::limbs
