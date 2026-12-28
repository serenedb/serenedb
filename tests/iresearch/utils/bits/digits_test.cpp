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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <string>
#include <vector>

#include "iresearch/utils/bits/digits.hpp"

namespace {

template<int DigitBits>
std::string DigitByDigit(unsigned __int128 value, bool upper) {
  std::string digits;
  do {
    const auto digit = static_cast<unsigned>(value & ((1U << DigitBits) - 1));
    digits += (upper ? "0123456789ABCDEF" : "0123456789abcdef")[digit];
    value >>= DigitBits;
  } while (value != 0);
  std::ranges::reverse(digits);
  return digits;
}

TEST(digits_test, digits_of_integers) {
  unsigned __int128 value = 0;
  for (int bits = 0; bits <= 128; ++bits) {
    const auto low = static_cast<uint64_t>(value);
    EXPECT_EQ(irs::DigitsText<1>{low}.View(), DigitByDigit<1>(low, false));
    EXPECT_EQ(irs::DigitsText<3>{low}.View(), DigitByDigit<3>(low, false));
    EXPECT_EQ(irs::DigitsText<4>{low}.View(), DigitByDigit<4>(low, false));
    EXPECT_EQ(irs::DigitsText<1>{value}.View(), DigitByDigit<1>(value, false));
    EXPECT_EQ(irs::DigitsText<3>{value}.View(), DigitByDigit<3>(value, false));
    EXPECT_EQ(irs::DigitsText<4>{value}.View(), DigitByDigit<4>(value, false));
    EXPECT_EQ((irs::DigitsText<4, true>{value}.View()),
              DigitByDigit<4>(value, true));
    value = value << 1 | (bits * 7 % 3 != 1);
  }
}

TEST(digits_test, bits_to_bytes) {
  for (size_t size = 0; size <= 33; ++size) {
    std::string bits;
    for (size_t i = 0; i != size; ++i) {
      bits += i * 5 % 7 < 3 ? '1' : '0';
    }
    std::vector<uint8_t> expected((size + 7) / 8);
    for (size_t i = 0; i != size; ++i) {
      const auto place = size - 1 - i;
      expected[expected.size() - 1 - place / 8] |=
        static_cast<uint8_t>((bits[i] - '0') << place % 8);
    }
    std::vector<uint8_t> bytes(expected.size());
    EXPECT_EQ(irs::BitsToBytes(bits, bytes.data()), size);
    EXPECT_EQ(bytes, expected);
  }
}

TEST(digits_test, hex_to_bytes) {
  const std::string hex = "0123456789abcdefABCDEF9";
  for (size_t from = 0; from <= hex.size(); ++from) {
    const auto digits = hex.substr(from);
    std::vector<uint8_t> expected((digits.size() + 1) / 2);
    for (size_t i = 0; i != digits.size(); ++i) {
      const auto place = digits.size() - 1 - i;
      expected[expected.size() - 1 - place / 2] |=
        static_cast<uint8_t>(absl::HexDigitValue(digits[i]) << 4 * (place % 2));
    }
    std::vector<uint8_t> bytes(expected.size());
    EXPECT_EQ(irs::HexToBytes(digits, bytes.data()), digits.size());
    EXPECT_EQ(bytes, expected);
  }
}

TEST(digits_test, first_wrong_character) {
  std::vector<uint8_t> bytes(16);
  for (size_t size = 1; size <= 19; ++size) {
    for (size_t at = 0; at != size; ++at) {
      for (int c = 0; c != 256; ++c) {
        std::string digits(size, '1');
        digits[at] = static_cast<char>(c);
        const bool is_bit = c == '0' || c == '1';
        ASSERT_EQ(irs::BitsToBytes(digits, bytes.data()), is_bit ? size : at)
          << c;
        ASSERT_EQ(irs::HexToBytes(digits, bytes.data()),
                  absl::IsHexDigit(digits[at]) ? size : at)
          << c;
      }
    }
  }
}

}  // namespace
