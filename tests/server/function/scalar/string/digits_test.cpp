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

#include "server/function/scalar/string/digits.hpp"

#include <absl/algorithm/container.h>
#include <absl/numeric/int128.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <string_view>

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"

namespace duckdb {
namespace {

std::string DigitByDigit(absl::uint128 value, int digit_bits,
                         std::string_view symbols) {
  std::string digits;
  do {
    digits +=
      symbols[absl::Uint128Low64(value) & ((uint64_t{1} << digit_bits) - 1)];
    value >>= digit_bits;
  } while (value != 0);
  absl::c_reverse(digits);
  return digits;
}

template<uint32_t DigitBits, bool IsUpper>
void CheckNumber(ArenaAllocator& arena, absl::uint128 value) {
  const auto digits = DigitByDigit(
    value, DigitBits, IsUpper ? "0123456789ABCDEF" : "0123456789abcdef");
  EXPECT_EQ((WriteNumber<DigitBits, IsUpper>(arena, value).GetString()),
            digits);
  EXPECT_EQ((WriteNumber<DigitBits, IsUpper>(arena, value, true).GetString()),
            "-" + digits);
  if (absl::Uint128High64(value) == 0) {
    const auto low = absl::Uint128Low64(value);
    EXPECT_EQ((WriteNumber<DigitBits, IsUpper>(arena, low).GetString()),
              digits);
  }
}

TEST(DigitsTest, NumbersOfEveryWidth) {
  ArenaAllocator arena{Allocator::DefaultAllocator()};
  absl::uint128 value = 0;
  for (int bits = 0; bits <= 128; ++bits) {
    CheckNumber<1, true>(arena, value);
    CheckNumber<4, false>(arena, value);
    CheckNumber<4, true>(arena, value);
    const auto low = absl::Uint128Low64(value);
    EXPECT_EQ(WriteOctal(arena, low).GetString(),
              DigitByDigit(low, 3, "01234567"));
    value = value << 1 | (bits * 7 % 3 != 1);
  }
}

}  // namespace
}  // namespace duckdb
