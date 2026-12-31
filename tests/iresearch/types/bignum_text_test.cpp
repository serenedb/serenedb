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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {
namespace {

std::string BytesOf(std::string digits) {
  std::string bytes;
  while (!digits.empty()) {
    std::string quotient;
    uint32_t remainder = 0;
    for (const char digit : digits) {
      remainder = remainder * 10 + static_cast<uint32_t>(digit - '0');
      if (!quotient.empty() || remainder >= 256) {
        quotient.push_back(static_cast<char>('0' + remainder / 256));
      }
      remainder %= 256;
    }
    bytes.push_back(static_cast<char>(remainder));
    digits = std::move(quotient);
  }
  absl::c_reverse(bytes);
  return bytes;
}

std::string DigitsOf(std::string_view bytes) {
  std::string digits = "0";
  for (const char byte : bytes) {
    uint32_t carry = static_cast<uint8_t>(byte);
    for (auto& digit : digits) {
      carry += static_cast<uint32_t>(digit - '0') * 256;
      digit = static_cast<char>('0' + carry % 10);
      carry /= 10;
    }
    for (; carry != 0; carry /= 10) {
      digits.push_back(static_cast<char>('0' + carry % 10));
    }
  }
  absl::c_reverse(digits);
  return digits;
}

std::string BlobOf(std::string_view bytes, bool is_negative) {
  const auto header = static_cast<uint32_t>(bytes.size()) | 0x800000;
  std::string blob;
  for (const int shift : {16, 8, 0}) {
    blob.push_back(static_cast<char>(header >> shift));
  }
  blob += bytes;
  if (is_negative) {
    for (auto& byte : blob) {
      byte = static_cast<char>(~byte);
    }
  }
  return blob;
}

std::string CastText(std::string_view text) {
  Vector result{LogicalType::BIGNUM, 1};
  string_t blob;
  return Bignum::TryVarcharToBignum(string_t{text}, result, blob)
           ? blob.GetString()
           : std::string();
}

std::string Repeated(size_t size, std::string_view digits) {
  std::string number;
  for (size_t i = 0; i < size; ++i) {
    number.push_back(digits[i % digits.size()]);
  }
  return number;
}

std::string Random(std::mt19937& rng, size_t size) {
  std::string number(1, static_cast<char>('1' + rng() % 9));
  while (number.size() < size) {
    number.push_back(static_cast<char>('0' + rng() % 10));
  }
  return number;
}

std::string PlusOne(std::string digits) {
  for (auto digit = digits.rbegin(); digit != digits.rend(); ++digit) {
    if (*digit != '9') {
      ++*digit;
      return digits;
    }
    *digit = '0';
  }
  return "1" + digits;
}

void CheckBothWays(std::string_view digits, std::string_view bytes) {
  for (const bool is_negative : {false, true}) {
    const auto text = absl::StrCat(is_negative ? "-" : "", digits);
    SCOPED_TRACE(text);
    const auto blob = BlobOf(bytes, is_negative);
    EXPECT_EQ(Bignum::VarcharToBignum(text), blob);
    EXPECT_EQ(CastText(text), blob);
    const bignum_t value{string_t{blob}};
    EXPECT_EQ(Bignum::BignumToVarchar(value), text);
    const BignumDigits number{value};
    const auto bound = number.TextBound();
    auto room = std::make_unique_for_overwrite<char[]>(bound);
    const auto size =
      static_cast<size_t>(number.WriteText(room.get()) - room.get());
    ASSERT_LE(size, bound);
    EXPECT_EQ(std::string_view(room.get(), size), text);
  }
}

TEST(BignumTextTest, EveryDigitCountOfBothSigns) {
  std::mt19937 rng{18};
  for (size_t size = 1; size <= 200; ++size) {
    std::vector<std::string> numbers{
      Repeated(size, "9"),
      Repeated(size, "1"),
      "1" + std::string(size - 1, '0'),
      PlusOne("1" + std::string(size - 1, '0')),
    };
    for (int i = 0; i < 3; ++i) {
      numbers.push_back(Random(rng, size));
    }
    for (const auto& number : numbers) {
      CheckBothWays(number, BytesOf(number));
    }
  }
}

TEST(BignumTextTest, EveryByteCountOfBothSigns) {
  for (size_t size = 1; size <= 90; ++size) {
    std::string bytes(size, '\xff');
    CheckBothWays(DigitsOf(bytes), bytes);
    bytes.assign(size, '\0');
    bytes.front() = '\x01';
    CheckBothWays(DigitsOf(bytes), bytes);
    bytes.back() = '\x01';
    CheckBothWays(DigitsOf(bytes), bytes);
    bytes.front() = '\x80';
    CheckBothWays(DigitsOf(bytes), bytes);
  }
}

TEST(BignumTextTest, NumbersLongerThanTheRoomOnTheStack) {
  std::mt19937 rng{3000};
  for (const size_t size : {288, 289, 308, 309, 310, 1000, 3000}) {
    const auto number = Random(rng, size);
    CheckBothWays(number, BytesOf(number));
  }
}

TEST(BignumTextTest, SpellingsOfOneNumber) {
  for (const size_t size : {1, 2, 7, 8, 9, 17, 18, 19, 35, 36, 37, 54, 100}) {
    const auto number = Repeated(size, "102938475647");
    const auto bytes = BytesOf(number);
    std::string underscored;
    for (const char digit : number) {
      absl::StrAppend(&underscored, underscored.empty() ? "" : "_",
                      std::string_view(&digit, 1));
    }
    const std::string zeros(40, '0');
    for (const std::string_view sign : {"", "-"}) {
      const auto blob = BlobOf(bytes, !sign.empty());
      const std::string spellings[] = {
        absl::StrCat(sign, zeros, number),
        absl::StrCat(sign, number, "."),
        absl::StrCat(sign, number, ".4999999999999999999999"),
        absl::StrCat(sign, number, ".", zeros, "9"),
        absl::StrCat("  ", sign, number, " \t"),
        absl::StrCat(sign, underscored),
        absl::StrCat(sign, number, "e0"),
        absl::StrCat(sign, number, zeros, "E-40"),
        absl::StrCat(sign, number.substr(0, 1), ".", number.substr(1), "e",
                     size - 1),
        absl::StrCat(sign, "0.", number, "e+", size),
        absl::StrCat(sign, ".", number, "49e", size),
      };
      for (const auto& spelling : spellings) {
        SCOPED_TRACE(spelling);
        EXPECT_EQ(CastText(spelling), blob);
      }
    }
    EXPECT_EQ(CastText(absl::StrCat("+", number)), BlobOf(bytes, false));
  }
}

TEST(BignumTextTest, RoundsHalfAwayFromZero) {
  std::vector<std::string> numbers{"0", "9", "12345678901234567890"};
  for (const size_t size : {17, 18, 19, 35, 36, 37, 54, 154, 155, 300}) {
    numbers.push_back(Repeated(size, "9"));
  }
  for (const size_t words : {1, 2, 3, 16, 17}) {
    numbers.push_back(DigitsOf(std::string(8 * words, '\xff')));
  }
  for (const auto& number : numbers) {
    const auto bytes = BytesOf(PlusOne(number));
    for (const std::string_view sign : {"", "-"}) {
      const auto blob = BlobOf(bytes, !sign.empty());
      for (const std::string_view fraction :
           {".5", ".50000000000000000000", ".9", "5e-1", "_9e-1"}) {
        const auto text = absl::StrCat(sign, number, fraction);
        SCOPED_TRACE(text);
        EXPECT_EQ(CastText(text), blob);
      }
    }
  }
  EXPECT_EQ(CastText(".5"), BlobOf("\x01", false));
  EXPECT_EQ(CastText("-.5"), BlobOf("\x01", true));
}

TEST(BignumTextTest, PowersOfTenWithAnExponent) {
  for (const size_t exponent : {1, 17, 18, 19, 35, 36, 37, 100, 400}) {
    const auto number = "12" + std::string(exponent, '0');
    SCOPED_TRACE(exponent);
    EXPECT_EQ(CastText(absl::StrCat("12e", exponent)),
              BlobOf(BytesOf(number), false));
    EXPECT_EQ(CastText(absl::StrCat("-1.2e", exponent + 1)),
              BlobOf(BytesOf(number), true));
  }
}

TEST(BignumTextTest, ZeroHasNoSign) {
  constexpr std::string_view kZeros[] = {
    "0",     "-0",   "+0",       "-000", "0.",    ".0",       "-.4",  "-0.4999",
    "0e10", "-0e32767", "4e-1", "-5e-2", "9e-32768", "-0_0", " -0 "};
  const auto zero = BlobOf(std::string_view("\0", 1), false);
  for (const auto text : kZeros) {
    SCOPED_TRACE(text);
    EXPECT_EQ(CastText(text), zero);
    EXPECT_EQ(Bignum::VarcharToBignum(text), zero);
  }
  EXPECT_EQ(Bignum::BignumToVarchar(bignum_t{string_t{zero}}), "0");
}

TEST(BignumTextTest, RejectsWhatIsNoNumber) {
  constexpr std::string_view kTexts[] = {
    "",
    " ",
    "-",
    "+",
    ".",
    "-.",
    "+-1",
    "-+1",
    "1-",
    "x1",
    "12x",
    "12345678x",
    "123456789012345678x",
    "1..2",
    "1.2.3",
    "1.2x",
    "1e",
    "e5",
    "1e5x",
    "1e40000",
    "_1",
    "1_",
    "1__0",
    "1 2",
    "0x10",
    "1234567\xb2",
    std::string_view("1\0", 2),
  };
  for (const auto text : kTexts) {
    SCOPED_TRACE(text);
    EXPECT_EQ(CastText(text), "");
    EXPECT_THROW(Bignum::VarcharToBignum(text), irs::SqlException);
  }
}

}  // namespace
}  // namespace duckdb
