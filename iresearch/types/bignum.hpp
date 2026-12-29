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

#include <absl/base/internal/endian.h>
#include <absl/numeric/int128.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/cast_rows.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/text/form.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/interrupt_budget.hpp"
#include "iresearch/utils/math/limbs.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace duckdb::bignum {

inline constexpr uint32_t kHeaderBytes = 3;
inline constexpr uint32_t kMaxBytes = (uint32_t{1} << 23) - 1;
inline constexpr uint32_t kPositive = uint32_t{1} << 23;

template<typename T>
struct Small {
  T magnitude;
  uint64_t sign;
};

IRS_FORCE_INLINE inline uint64_t SignOf(const bignum_t& value) {
  return (uint64_t{static_cast<uint8_t>(*value.data.GetPrefix())} >> 7) - 1;
}

IRS_FORCE_INLINE inline uint64_t SignOfTop(uint64_t top) {
  return static_cast<uint64_t>(static_cast<int64_t>(top) >> 63);
}

template<typename T>
IRS_FORCE_INLINE bool Fits(const bignum_t& value) {
  return value.data.GetSize() <= kHeaderBytes + sizeof(T);
}

inline constexpr auto kTopShifts = [] {
  std::array<uint8_t, kHeaderBytes + 4 * sizeof(uint64_t) + 1> shifts{};
  for (size_t size = kHeaderBytes + 1; size != shifts.size(); ++size) {
    shifts[size] = (8 * kHeaderBytes - 8 * size) % 64;
  }
  return shifts;
}();

template<typename T>
IRS_FORCE_INLINE Small<T> ToSmall(const bignum_t& value) {
  SDB_ASSERT(Fits<T>(value));
  const auto sign = SignOf(value);
  const auto size = value.data.GetSize();
  const auto shift = kTopShifts[size];
  const auto load = [&](const char* data) IRS_FORCE_INLINE {
    return absl::big_endian::Load64(data) ^ sign;
  };
  if constexpr (std::is_same_v<T, uint64_t>) {
    return {load(value.data.GetPrefix() + kHeaderBytes) >> shift, sign};
  } else {
    static_assert(std::is_same_v<T, uhugeint_t>);
    const auto* const data = value.data.GetDataBranchless();
    const auto top = load(data + kHeaderBytes) >> shift;
    const auto low = load(data + size - sizeof(uint64_t));
    const bool is_word = Fits<uint64_t>(value);
    return {{IRS_UNPREDICTABLE(is_word) ? 0 : top,
             IRS_UNPREDICTABLE(is_word) ? top : low},
            sign};
  }
}

template<typename T>
IRS_FORCE_INLINE auto ToSmall(T value) {
  if constexpr (std::is_same_v<T, hugeint_t>) {
    const auto [upper, lower] = NumberText::Magnitude(value);
    return Small<uhugeint_t>{{upper, lower},
                             static_cast<uint64_t>(value.upper >> 63)};
  } else if constexpr (std::is_same_v<T, uhugeint_t>) {
    return Small<uhugeint_t>{value, 0};
  } else if constexpr (std::is_signed_v<T>) {
    return Small<uint64_t>{NumberText::Magnitude(value),
                           static_cast<uint64_t>(int64_t{value} >> 63)};
  } else {
    return Small<uint64_t>{value, 0};
  }
}

IRS_FORCE_INLINE inline uint64_t HeadOf(uint32_t bytes, uint64_t sign,
                                        uint8_t first) {
  const auto header = (kPositive | bytes) ^ static_cast<uint32_t>(sign);
  return uint64_t{absl::big_endian::FromHost32(header << 8 | first)} << 32 |
         (kHeaderBytes + bytes);
}

IRS_FORCE_INLINE inline bignum_t FromWords(uint64_t head, uint64_t tail) {
  return bignum_t{std::bit_cast<string_t>(std::array{head, tail})};
}

IRS_FORCE_INLINE inline bignum_t FromSmall(const Small<uint64_t>& value) {
  const auto [magnitude, sign] = value;
  SDB_ASSERT(magnitude != 0 || sign == 0);
  const auto bytes =
    static_cast<uint32_t>(std::bit_width(magnitude | 1) + 7) / 8;
  const auto payload = (magnitude ^ sign) << (64 - 8 * bytes);
  return FromWords(HeadOf(bytes, sign, static_cast<uint8_t>(payload >> 56)),
                   absl::big_endian::FromHost64(payload << 8));
}

IRS_FORCE_INLINE inline bignum_t FromHead(char* out, uint32_t bytes,
                                          uint64_t sign, uint64_t payload) {
  const auto head = HeadOf(bytes, sign, static_cast<uint8_t>(payload >> 56));
  absl::little_endian::Store32(out, static_cast<uint32_t>(head >> 32));
  absl::big_endian::Store64(out + kHeaderBytes, payload);
  return FromWords(head, reinterpret_cast<uintptr_t>(out));
}

IRS_FORCE_INLINE inline bignum_t FromSmall(ArenaAllocator& arena,
                                           const Small<uhugeint_t>& value) {
  const auto [magnitude, sign] = value;
  if (magnitude.upper == 0) [[likely]] {
    return FromSmall({magnitude.lower, sign});
  }
  static constexpr uint32_t kInlineBytes =
    string_t::INLINE_LENGTH - kHeaderBytes;
  const auto bytes =
    8 + static_cast<uint32_t>(std::bit_width(magnitude.upper) + 7) / 8;
  const auto upper = magnitude.upper ^ sign;
  const auto lower = magnitude.lower ^ sign;
  if (bytes == kInlineBytes) {
    return FromWords(HeadOf(bytes, sign, static_cast<uint8_t>(upper)),
                     absl::big_endian::FromHost64(lower));
  }
  const auto size = kHeaderBytes + bytes;
  auto* const out = char_ptr_cast(arena.Allocate(size));
  absl::big_endian::Store64(out + size - 8, lower);
  return FromHead(
    out, bytes, sign,
    absl::Uint128High64(absl::MakeUint128(upper, lower) << (128 - 8 * bytes)));
}

IRS_FORCE_INLINE inline bool IsZero(const bignum_t& value) {
  return std::bit_cast<std::array<uint64_t, 2>>(value.data)[0] ==
         HeadOf(1, 0, 0);
}

bool IsValid(const bignum_t& value);

bignum_t FromLimbs(ArenaAllocator& arena, std::span<const uint64_t> magnitude,
                   uint64_t sign);

bignum_t NegateLong(ArenaAllocator& arena, const bignum_t& value);

IRS_FORCE_INLINE inline bignum_t Negate(ArenaAllocator& arena,
                                        const bignum_t& value) {
  if (!value.data.IsInlined()) [[unlikely]] {
    return NegateLong(arena, value);
  }
  const auto [head, tail] = std::bit_cast<std::array<uint64_t, 2>>(value.data);
  const uint64_t flip = IsZero(value) ? 0 : ~uint64_t{0};
  const auto half = 4 * (value.data.GetSize() - string_t::PREFIX_LENGTH);
  return FromWords(head ^ flip << 32,
                   tail ^ (flip & ~(~uint64_t{0} << half << half)));
}

template<typename T>
IRS_FORCE_INLINE bool ToInteger(const bignum_t& value, T& result) {
  using Magnitude =
    std::conditional_t<sizeof(T) <= sizeof(uint64_t), uint64_t, uhugeint_t>;
  if (!Fits<Magnitude>(value)) [[unlikely]] {
    return false;
  }
  const auto [magnitude, sign] = ToSmall<Magnitude>(value);
  if constexpr (std::is_same_v<Magnitude, uint64_t>) {
    constexpr auto kMax = static_cast<uint64_t>(NumericLimits<T>::Maximum());
    if (magnitude > (std::is_signed_v<T> ? kMax + (sign & 1) : kMax & ~sign))
      [[unlikely]] {
      return false;
    }
    result = static_cast<T>((magnitude ^ sign) - sign);
  } else {
    const auto signs = absl::MakeUint128(sign, sign);
    const auto bits = (magnitude.ToUint128() ^ signs) - signs;
    if constexpr (std::is_same_v<T, hugeint_t>) {
      result = {static_cast<int64_t>(absl::Uint128High64(bits)),
                absl::Uint128Low64(bits)};
      if (static_cast<uint64_t>(result.upper >> 63) != sign) [[unlikely]] {
        return false;
      }
    } else {
      if (sign != 0) [[unlikely]] {
        return false;
      }
      result = magnitude;
    }
  }
  return true;
}

double LongMagnitude(const bignum_t& value);

template<typename T>
IRS_FORCE_INLINE T ToFloating(const bignum_t& value) {
  const auto magnitude = [&]() IRS_FORCE_INLINE {
    if (Fits<uhugeint_t>(value)) [[likely]] {
      const auto small = ToSmall<uhugeint_t>(value).magnitude;
      return irs::casts::WideToFloating<T>(small.upper, small.lower);
    }
    if constexpr (std::is_same_v<T, float>) {
      return std::numeric_limits<float>::infinity();
    } else {
      return LongMagnitude(value);
    }
  }();
  return SignOf(value) != 0 ? -magnitude : magnitude;
}

bool FromLongFloating(ArenaAllocator& arena, double value, bignum_t& result);

IRS_FORCE_INLINE inline bool FromFloating(ArenaAllocator& arena, double value,
                                          bignum_t& result) {
  const auto rounded = std::nearbyint(value);
  const auto magnitude = std::abs(rounded);
  if (!(magnitude < 0x1p64)) [[unlikely]] {
    return FromLongFloating(arena, rounded, result);
  }
  result = FromSmall(
    {static_cast<uint64_t>(magnitude), rounded < 0 ? ~uint64_t{0} : 0});
  return true;
}

class Text {
 public:
  explicit Text(ClientContext* context) : _converter{context} {}

  static size_t Bound(const bignum_t& value) {
    return value.data.GetSize() * 617 / 256 + NumberText::SLACK;
  }

  IRS_FORCE_INLINE char* Write(const bignum_t& value, char* out) {
    if (!Fits<uhugeint_t>(value)) [[unlikely]] {
      return WriteLong(value, out);
    }
    const auto [magnitude, sign] = ToSmall<uhugeint_t>(value);
    *out = '-';
    return NumberText::WriteUnsigned(magnitude, out + (sign & 1));
  }

  TextFailure Read(const string_t& text, ArenaAllocator& arena,
                   bignum_t& result);

 private:
  char* WriteLong(const bignum_t& value, char* out);
  TextFailure ReadLong(std::string_view text, ArenaAllocator& arena,
                       bignum_t& result);
  TextFailure ReadDigits(std::string_view digits, bool round_up,
                         bool is_negative, ArenaAllocator& arena,
                         bignum_t& result);

  irs::limbs::DecimalConverter _converter;
  irs::ScratchVector<uint64_t> _limbs;
  irs::ScratchVector<uint64_t> _parts;
};

std::string ToString(const bignum_t& value);

class Arithmetic {
 public:
  Arithmetic(ArenaAllocator& arena, ClientContext* context)
    : _arena{arena}, _budget{context} {}
  Arithmetic(const Arithmetic&) = delete;

  bignum_t Add(const bignum_t& left, const bignum_t& right, bool is_subtract);
  bignum_t Multiply(const bignum_t& left, const bignum_t& right);
  bignum_t Divide(const bignum_t& left, const bignum_t& right, bool is_modulo);

 private:
  const irs::limbs::Divisor& DivisorOf(const bignum_t& value);

  ArenaAllocator& _arena;
  irs::InterruptBudget _budget;
  irs::ScratchVector<uint64_t> _room;
  irs::ScratchVector<uint64_t> _divisor_limbs;
  std::array<uint64_t, 2> _divided_by;
  std::optional<irs::limbs::Divisor> _divisor;
};

struct Sum {
  union {
    std::array<uint64_t, 3> small{};
    uint64_t* limbs;
  };
  uint32_t size = 0;
  bool is_set = false;
};

void AddLong(ArenaAllocator& arena, Sum& sum, const bignum_t& value);

IRS_FORCE_INLINE inline void Add(ArenaAllocator& arena, Sum& sum,
                                 const bignum_t& value) {
  sum.is_set = true;
  if (sum.size != 0 || !Fits<uhugeint_t>(value)) [[unlikely]] {
    AddLong(arena, sum, value);
    return;
  }
  const auto [magnitude, sign] = ToSmall<uhugeint_t>(value);
  unsigned long long carry = sign & 1;
  sum.small[0] =
    __builtin_addcll(sum.small[0], magnitude.lower ^ sign, carry, &carry);
  sum.small[1] =
    __builtin_addcll(sum.small[1], magnitude.upper ^ sign, carry, &carry);
  sum.small[2] += sign + carry;
}

void AddRepeated(ArenaAllocator& arena, Sum& sum, const bignum_t& value,
                 uint64_t count);

void Merge(ArenaAllocator& arena, Sum& target, const Sum& source);

bignum_t Total(ArenaAllocator& arena, const Sum& sum);

}  // namespace duckdb::bignum
