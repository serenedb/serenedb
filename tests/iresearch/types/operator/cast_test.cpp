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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <string_view>
#include <type_traits>

#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/convert_to_string.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::BaseUUID;
using duckdb::Cast;
using duckdb::ConvertToString;
using duckdb::string_t;
using duckdb::TryCast;

template<typename To, typename From>
void CheckRejected(From value) {
  To result;
  EXPECT_THROW((Cast::Operation<From, To>(value)),
               duckdb::InvalidInputException);
  EXPECT_FALSE(TryCast::Operation(value, result));
}

template<typename To, typename From>
void CheckNumbers(std::initializer_list<From> accepted,
                  std::initializer_list<From> rejected) {
  for (const auto value : accepted) {
    SCOPED_TRACE(value);
    const auto expected = [&] {
      if constexpr (std::is_floating_point_v<From>) {
        return static_cast<To>(std::nearbyint(value));
      } else {
        return static_cast<To>(value);
      }
    }();
    EXPECT_EQ((Cast::Operation<From, To>(value)), expected);
    To result;
    ASSERT_TRUE(TryCast::Operation(value, result));
    EXPECT_EQ(result, expected);
  }
  for (const auto value : rejected) {
    SCOPED_TRACE(value);
    CheckRejected<To>(value);
  }
}

template<typename T>
struct TextCase {
  std::string_view text;
  T expected;
};

template<typename T>
void CheckText(std::initializer_list<TextCase<T>> accepted,
               std::initializer_list<std::string_view> rejected) {
  for (const auto& [text, expected] : accepted) {
    SCOPED_TRACE(text);
    const string_t input{text};
    const auto cast = Cast::Operation<string_t, T>(input);
    T result;
    ASSERT_TRUE(TryCast::Operation(input, result));
    if constexpr (std::is_floating_point_v<T>) {
      EXPECT_TRUE(duckdb::ApproxEqual(cast, expected));
      EXPECT_TRUE(duckdb::ApproxEqual(result, expected));
      const auto rendered = ConvertToString::Operation(expected);
      const auto parsed = Cast::Operation<string_t, T>(string_t{rendered});
      EXPECT_TRUE(duckdb::ApproxEqual(parsed, expected)) << rendered;
    } else {
      EXPECT_EQ(cast, expected);
      EXPECT_EQ(result, expected);
      if constexpr (!std::is_same_v<T, bool>) {
        const auto trimmed = absl::StripAsciiWhitespace(text);
        if (!trimmed.contains('e') && !trimmed.starts_with('+')) {
          EXPECT_EQ(ConvertToString::Operation(result),
                    trimmed.substr(0, trimmed.find('.')));
        }
      }
    }
  }
  for (const auto text : rejected) {
    SCOPED_TRACE(text);
    CheckRejected<T>(string_t{text});
  }
}

template<typename T>
void CheckExponents() {
  T expected = 1;
  constexpr auto kLast = std::numeric_limits<T>::digits10;
  for (int32_t exponent = 0; exponent < 100; ++exponent) {
    for (const auto sign : {-1, 1}) {
      const auto text = absl::StrCat(sign < 0 ? "-1e" : "1e", exponent);
      SCOPED_TRACE(text);
      T result;
      if (exponent <= kLast) {
        ASSERT_TRUE(TryCast::Operation(string_t{text}, result));
        EXPECT_EQ(result, sign * expected);
      } else {
        EXPECT_FALSE(TryCast::Operation(string_t{text}, result));
      }
    }
    if (exponent < kLast) {
      expected *= 10;
    }
  }
}

TEST(CastOperatorsTest, Boolean) {
  CheckText<bool>(
    {
      {"true", true},
      {"false", false},
      {"TRUE", true},
      {"FALSE", false},
      {"T", true},
      {"F", false},
      {"1", true},
      {"0", false},
      {"False", false},
      {"True", true},
    },
    {"304", "1002", "blabla", "", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaa"});
}

TEST(CastOperatorsTest, Int8) {
  CheckNumbers<int8_t, int16_t>({10, -10, 127, -128}, {128, -129, 1000, -1000});
  CheckNumbers<int8_t, int32_t>({10, -10, 127, -128},
                                {128, -129, 1000000, -1000000});
  CheckNumbers<int8_t, int64_t>({10, -10, 127, -128},
                                {128, -129, 10000000000LL, -10000000000LL});
  CheckNumbers<int8_t, float>(
    {10, -10, 127, -128, 1.3f, -2.7f},
    {128, -129, 10000000000.0f, -10000000000.0f, 1e30f, -1e30f});
  CheckNumbers<int8_t, double>(
    {10, -10, 127, -128, 1.3, -2.7},
    {128, -129, 10000000000.0, -10000000000.0, 1e100, -1e100});
  CheckText<int8_t>(
    {
      {"10", 10},
      {"+10", 10},
      {"-10", -10},
      {"127", 127},
      {"-128", -128},
      {"1.3", 1},
      {"1e2", 100},
      {"2e1", 20},
      {"2e0", 2},
      {"20e-1", 2},
      {"1.", 1},
      {"  3", 3},
      {" 3   ", 3},
      {"\t3 \t \n", 3},
    },
    {"128", "-129",
     "10000000000000000000000000000000000000000000000000000000000000", "aaaa",
     "19A", "", "1e3", "1e", "1e-", "1e100", "1e100000000", "10000e-1", " 3 2",
     "+"});
  CheckExponents<int8_t>();
}

TEST(CastOperatorsTest, Int16) {
  CheckNumbers<int16_t, int32_t>({10, -10, 127, -127, 32767, -32768},
                                 {32768, -32769, 1000000, -1000000});
  CheckNumbers<int16_t, int64_t>(
    {10, -10, 127, -127, 32767, -32768},
    {32768, -32769, 10000000000LL, -10000000000LL});
  CheckNumbers<int16_t, float>(
    {10.0f, -10.0f, 32767.0f, -32768.0f, 1.3f, -2.7f},
    {32768.0f, -32769.0f, 10000000000.0f, -10000000000.0f, 1e30f, -1e30f});
  CheckNumbers<int16_t, double>(
    {10, -10, 32767, -32768, 1.3, -2.7},
    {32768, -32769, 10000000000.0, -10000000000.0, 1e100, -1e100});
  CheckText<int16_t>(
    {
      {"10", 10},
      {"-10", -10},
      {"32767", 32767},
      {"-32768", -32768},
      {"1.3", 1},
      {"3e4", 30000},
      {"250e2", 25000},
      {"3e+4", 30000},
      {"3e0", 3},
      {"30e-1", 3},
    },
    {"32768", "-32769",
     "10000000000000000000000000000000000000000000000000000000000000", "aaaa",
     "19A", "", "1.A", "1e", "1e-", "1e100", "1e100000000", "+"});
  CheckExponents<int16_t>();
}

TEST(CastOperatorsTest, Int32) {
  CheckNumbers<int32_t, int64_t>(
    {10, -10, 127, -127, 32767, -32768, 2147483647LL, -2147483648LL},
    {2147483648LL, -2147483649LL, 10000000000LL, -10000000000LL});
  CheckNumbers<int32_t, float>(
    {10.0f, -10.0f, 2000000000.0f, -2000000000.0f, 1.3f, -2.7f},
    {3000000000.0f, -3000000000.0f, 10000000000.0f, -10000000000.0f, 1e30f,
     -1e30f});
  CheckNumbers<int32_t, double>(
    {10, -10, 32767.0, -32768.0, 1.3, -2.7, 2147483647.0, -2147483648.0},
    {2147483648.0, -2147483649.0, 10000000000.0, -10000000000.0, 1e100,
     -1e100});
  CheckText<int32_t>(
    {
      {"10", 10},
      {"-10", -10},
      {"2147483647", 2147483647},
      {"-2147483647", -2147483647},
      {"1.3", 1},
      {"-1.3", -1},
      {"1e6", 1000000},
    },
    {"2147483648", "-2147483649",
     "10000000000000000000000000000000000000000000000000000000000000", "aaaa",
     "19A", "", "1.A", "1e1e1e1"});
  CheckExponents<int32_t>();
}

TEST(CastOperatorsTest, Int64) {
  CheckNumbers<int64_t, float>(
    {10.0f, -10.0f, 32767.0f, -32768.0f, 1.3f, -2.7f, 2000000000.0f,
     -2000000000.0f, 4000000000000000000.0f, -4000000000000000000.0f},
    {20000000000000000000.0f, -20000000000000000000.0f, 1e30f, -1e30f});
  CheckNumbers<int64_t, double>(
    {10, -10, 32767, -32768, 1.3, -2.7, 2147483647, -2147483648.0,
     4611686018427387904.0, -4611686018427387904.0},
    {18446744073709551616.0, -18446744073709551617.0, 1e100, -1e100});
  CheckText<int64_t>(
    {
      {"10", 10},
      {"-10", -10},
      {"9223372036854775807", 9223372036854775807LL},
      {"-9223372036854775807", -9223372036854775807LL},
      {"1.3", 1},
      {"-9223372036854775807.1293813", -9223372036854775807LL},
      {"1e18", 1000000000000000000LL},
      {"1e+18", 1000000000000000000LL},
      {"1.", 1},
    },
    {"9223372036854775808", "-9223372036854775809",
     "10000000000000000000000000000000000000000000000000000000000000", "aaaa",
     "19A", "", "1.A", "1.2382398723A", "1e++1", "1e+1+1", "1e+1-1", "+"});
  CheckExponents<int64_t>();
}

TEST(CastOperatorsTest, Float) {
  CheckText<float>(
    {
      {"1.3", 1.3f},
      {"1.34514", 1.34514f},
      {"1e10", 1e10f},
      {"1e-2", 1e-2f},
      {"-1e-1", -1e-1f},
      {"1.1781237378938173987123987123981723981723981723987123",
       1.1781237378938173987123987123981723981723981723987123f},
      {"1.123456789", 1.123456789f},
      {"1.", 1.0f},
    },
    {"-", "", "aaa", "12aaa", "1e10e10", "1e", "1e-", "1e10a",
     "1.1781237378938173987123987123981723981723981723934834583490587123w",
     "1.2.3"});
}

TEST(CastOperatorsTest, Double) {
  CheckText<double>(
    {
      {"1.3", 1.3},
      {"+1.3", 1.3},
      {"1.34514", 1.34514},
      {"1e10", 1e10},
      {"1e-2", 1e-2},
      {"-1e-1", -1e-1},
      {"1.1781237378938173987123987123981723981723981723987123",
       1.1781237378938173987123987123981723981723981723987123},
      {"1.123456789", 1.123456789},
      {"1.", 1.0},
      {"-1.2", -1.2},
      {"-1.2e1", -12},
      {" 1.2 ", 1.2},
      {"  1.2e2  ", 120},
      {" \t 1.2e2 \t", 120},
    },
    {"-", "", "aaa", "12aaa", "1e10e10", "1e", "1e-", "1e10a",
     "1.1781237378938173987123987123981723981723981723934834583490587123w",
     "1.2.3", "1.222.", "1..", "1 . 2", "1. 2", "1.2 e20", "+"});
}

TEST(CastOperatorsTest, StrictUuidChecksEveryDash) {
  constexpr char kValid[] = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
  duckdb::hugeint_t expected;
  ASSERT_TRUE(BaseUUID::FromString(kValid, expected, true));
  duckdb::hugeint_t from_c_string;
  ASSERT_TRUE(BaseUUID::FromCString(kValid, sizeof(kValid) - 1, from_c_string));
  EXPECT_EQ(from_c_string, expected);
  for (const std::string_view moved : {
         "a0eebc99-9c0-b4ef8-bb6d-6bb9bd380a11",
         "a0eebc99-9c0b-4ef-8bb6d-6bb9bd380a11",
         "a0eebc99-9c0b-4ef8-bb6-d6bb9bd380a11",
       }) {
    SCOPED_TRACE(moved);
    duckdb::hugeint_t parsed;
    ASSERT_TRUE(BaseUUID::FromString(moved, parsed, false));
    EXPECT_EQ(parsed, expected);
    EXPECT_FALSE(BaseUUID::FromString(moved, parsed, true));
  }
}

}  // namespace
