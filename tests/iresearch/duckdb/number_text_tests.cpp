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

#include <charconv>
#include <cstdint>
#include <cstring>
#include <iresearch/common/number_text.hpp>
#include <limits>
#include <random>
#include <string>
#include <string_view>

#include "tests_shared.hpp"

namespace {

using duckdb::NumberText;

struct Dispatched {
  static char* WriteUnsigned(uint64_t value, char* out) {
    return NumberText::WriteUnsigned(value, out);
  }
  static char* WriteSigned(int64_t value, char* out) {
    return NumberText::WriteSigned(value, out);
  }
};

template<typename Writer>
void ExpectToCharsText(uint64_t value) {
  char expected[32];
  char actual[NumberText::SLACK];
  const std::string_view want(
    expected,
    std::to_chars(expected, expected + sizeof(expected), value).ptr - expected);
  EXPECT_EQ(
    std::string_view(actual, Writer::WriteUnsigned(value, actual) - actual),
    want)
    << value;
  const int64_t negative = -static_cast<int64_t>(value >> 1);
  const std::string_view want_signed(
    expected,
    std::to_chars(expected, expected + sizeof(expected), negative).ptr -
      expected);
  EXPECT_EQ(
    std::string_view(actual, Writer::WriteSigned(negative, actual) - actual),
    want_signed)
    << negative;
  if constexpr (requires { Writer::WriteUnsignedExact(value, 1, actual); }) {
    char guarded[64];
    std::memset(guarded, '?', sizeof(guarded));
    char* out = guarded + 16;
    const auto digits = static_cast<uint32_t>(want.size());
    EXPECT_EQ(Writer::WriteUnsignedExact(value, digits, out), out + digits)
      << value;
    EXPECT_EQ(std::string_view(out, digits), want) << value;
    EXPECT_EQ(std::string_view(guarded, 16), std::string(16, '?')) << value;
    EXPECT_EQ(std::string_view(out + digits, 16), std::string(16, '?'))
      << value;
  }
}

template<typename Writer>
void ExpectWriterMatchesToChars() {
  for (uint64_t value = 0; value < 100000; ++value) {
    ExpectToCharsText<Writer>(value);
  }
  for (uint64_t power = 10; power <= std::numeric_limits<uint64_t>::max() / 10;
       power *= 10) {
    ExpectToCharsText<Writer>(power - 1);
    ExpectToCharsText<Writer>(power);
    ExpectToCharsText<Writer>(power + 1);
  }
  std::mt19937_64 rng{42};
  for (int i = 0; i < 100000; ++i) {
    const uint64_t value = rng();
    ExpectToCharsText<Writer>(value);
    ExpectToCharsText<Writer>(value >> (value % 64));
  }
  ExpectToCharsText<Writer>(std::numeric_limits<uint64_t>::max());
  char actual[NumberText::SLACK];
  EXPECT_EQ(
    std::string_view(
      actual, Writer::WriteSigned(std::numeric_limits<int64_t>::min(), actual) -
                actual),
    "-9223372036854775808");
}

TEST(NumberTextTest, DispatchedWriterMatchesToChars) {
  ExpectWriterMatchesToChars<Dispatched>();
}

#if DUCKDB_NUMBER_TEXT_SIMD
TEST(NumberTextTest, TreeWriterMatchesToChars) {
  ExpectWriterMatchesToChars<NumberText::Tree>();
}

TEST(NumberTextTest, VaryingWriterMatchesToChars) {
  ExpectWriterMatchesToChars<NumberText::Varying>();
}
#endif

#if ZMIJ_USE_IFMA
TEST(NumberTextTest, IfmaWriterMatchesToChars) {
  if (!NumberText::HasIfma()) {
    GTEST_SKIP() << "no AVX-512 IFMA";
  }
  ExpectWriterMatchesToChars<NumberText::Ifma>();
}

TEST(NumberTextTest, IfmaVaryingWriterMatchesToChars) {
  if (!NumberText::HasIfma()) {
    GTEST_SKIP() << "no AVX-512 IFMA";
  }
  ExpectWriterMatchesToChars<NumberText::IfmaVarying>();
}
#endif

}  // namespace
