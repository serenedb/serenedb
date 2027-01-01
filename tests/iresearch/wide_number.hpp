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
#include <absl/strings/escaping.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <random>
#include <ranges>
#include <string>
#include <vector>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"

namespace tests {

using Wide = std::array<uint64_t, 24>;

inline Wide WideOf(absl::int128 value) {
  Wide number;
  number.fill(value < 0 ? ~uint64_t{0} : 0);
  number[0] = absl::Int128Low64(value);
  number[1] = static_cast<uint64_t>(absl::Int128High64(value));
  return number;
}

inline bool IsNegative(const Wide& number) { return number.back() >> 63 != 0; }

inline Wide Plus(const Wide& left, const Wide& right) {
  Wide sum;
  unsigned long long carry = 0;
  for (size_t i = 0; i != sum.size(); ++i) {
    sum[i] = __builtin_addcll(left[i], right[i], carry, &carry);
  }
  return sum;
}

inline Wide Times(const Wide& left, const Wide& right) {
  Wide product{};
  for (size_t row = 0; row != product.size(); ++row) {
    uint64_t carry = 0;
    for (size_t i = 0; row + i != product.size(); ++i) {
      const auto next =
        absl::uint128{left[i]} * right[row] + product[row + i] + carry;
      product[row + i] = absl::Uint128Low64(next);
      carry = absl::Uint128High64(next);
    }
  }
  return product;
}

inline Wide Negated(Wide number) {
  for (auto& limb : number) {
    limb = ~limb;
  }
  return Plus(number, WideOf(1));
}

inline Wide MagnitudeOf(const Wide& number) {
  return IsNegative(number) ? Negated(number) : number;
}

inline bool IsRemainder(const Wide& remainder, const Wide& number,
                        const Wide& divisor) {
  const bool is_less =
    IsNegative(Plus(MagnitudeOf(remainder), Negated(MagnitudeOf(divisor))));
  return is_less &&
         (remainder == Wide{} || IsNegative(remainder) == IsNegative(number));
}

inline Wide ShiftedRight(const Wide& magnitude, int bits) {
  Wide shifted;
  for (size_t i = 0; i != shifted.size(); ++i) {
    const auto next = i + 1 == shifted.size() ? 0 : magnitude[i + 1];
    shifted[i] = magnitude[i] >> bits | next << (64 - bits);
  }
  return shifted;
}

inline std::string StoredBytes(const Wide& number) {
  std::string payload;
  for (const auto limb : MagnitudeOf(number) | std::views::reverse) {
    for (int shift = 56; shift >= 0; shift -= 8) {
      payload.push_back(static_cast<char>(limb >> shift));
    }
  }
  payload.erase(0,
                std::min(payload.find_first_not_of('\0'), payload.size() - 1));
  const auto size = payload.size();
  std::string bytes{
    '\x80',
    static_cast<char>(size >> 8),
    static_cast<char>(size),
  };
  bytes += payload;
  if (IsNegative(number)) {
    for (auto& byte : bytes) {
      byte = static_cast<char>(~byte);
    }
  }
  return bytes;
}

inline Wide WideOf(const duckdb::bignum_t& value) {
  const auto bytes = value.data.AsView();
  const bool is_negative = static_cast<uint8_t>(bytes.front()) < 0x80;
  Wide number{};
  for (size_t i = 0; i != bytes.size() - duckdb::bignum::kHeaderBytes; ++i) {
    const auto byte = static_cast<uint8_t>(bytes[bytes.size() - 1 - i] ^
                                           (is_negative ? '\xff' : '\0'));
    number[i / 8] |= uint64_t{byte} << (8 * (i % 8));
  }
  return is_negative ? Negated(number) : number;
}

inline duckdb::bignum_t Stored(duckdb::ArenaAllocator& arena,
                               const Wide& number) {
  return duckdb::bignum_t{arena.MakeString(StoredBytes(number))};
}

inline void Expect(const Wide& expected, const duckdb::bignum_t& value) {
  const auto bytes = StoredBytes(expected);
  ASSERT_EQ(absl::BytesToHexString(bytes),
            absl::BytesToHexString(value.data.AsView()));
  ASSERT_TRUE(duckdb::bignum::IsValid(value));
  using Words = std::array<uint64_t, 2>;
  const duckdb::string_t rebuilt{bytes};
  const auto expected_words = std::bit_cast<Words>(rebuilt);
  const auto words = std::bit_cast<Words>(value.data);
  ASSERT_EQ(expected_words[0], words[0]);
  if (rebuilt.IsInlined()) {
    ASSERT_EQ(expected_words[1], words[1]);
  }
}

class WideNumbers {
 public:
  explicit WideNumbers(uint64_t seed) : _rng{seed} {}

  size_t Below(size_t end) { return _rng() % end; }

  Wide Next(size_t bytes) {
    Wide number{};
    const size_t kinds = Below(2) == 0 ? 1 : 8;
    uint8_t run = 0;
    for (size_t i = 0; i != bytes; ++i) {
      const auto kind = Below(kinds);
      if (kind == 1) {
        run = static_cast<uint8_t>(~run);
      }
      auto byte = kind == 0 ? static_cast<uint8_t>(_rng()) : run;
      if (i + 1 == bytes && byte == 0) {
        byte = 1;
      }
      number[i / 8] |= uint64_t{byte} << (8 * (i % 8));
    }
    return Below(2) == 0 ? number : Negated(number);
  }

 private:
  std::mt19937_64 _rng;
};

inline std::vector<Wide> WideNumbersAroundByteBoundaries() {
  std::vector<Wide> values;
  for (const int value : {0, 1, 2, 7, 10}) {
    values.push_back(WideOf(value));
  }
  auto power = WideOf(1);
  for (int bit = 1; bit != 138; ++bit) {
    power = Plus(power, power);
    if (bit % 8 == 0 || bit % 8 == 7) {
      for (const int delta : {-2, -1, 0, 1}) {
        values.push_back(Plus(power, WideOf(delta)));
      }
    }
  }
  const auto positive = values.size();
  for (size_t i = 0; i != positive; ++i) {
    values.push_back(Negated(values[i]));
  }
  return values;
}

}  // namespace tests
