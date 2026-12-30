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

#include <absl/strings/str_cat.h>

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <string>
#include <string_view>
#include <type_traits>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/text/form.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/timestamp_base.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::Date;
using duckdb::date_t;
using duckdb::dtime_ns_t;
using duckdb::dtime_t;
using duckdb::hugeint_t;
using duckdb::idx_t;
using duckdb::Interval;
using duckdb::NumericLimits;
using duckdb::TextFailure;
using duckdb::TextForm;
using duckdb::TextParse;
using duckdb::TextParsed;
using duckdb::Time;
using duckdb::Timestamp;
using duckdb::timestamp_ms_t;
using duckdb::timestamp_ns_t;
using duckdb::timestamp_sec_t;
using duckdb::timestamp_t;
using duckdb::uhugeint_t;

struct ParseBuffer {
  explicit ParseBuffer(std::string_view text) : size{text.size()} {
    SDB_ASSERT(size <= sizeof(bytes));
    std::memcpy(bytes, text.data(), size);
    std::memset(bytes + size, 'x', sizeof(bytes) - size);
  }

  const char* Limit() const { return bytes + sizeof(bytes); }

  char bytes[96];
  idx_t size;
};

// Exercise the wire reader's shared numeric entry point on the fixed cases.
template<typename Form>
TextParsed ParseNumber(std::string_view text, auto& out) {
  const ParseBuffer input{text};
  return TextParse::Number<Form>(input.bytes, input.size, input.Limit(), '.',
                                 out);
}

template<typename Form, typename T>
void CheckNumber(std::string_view text, T expected) {
  T out = 0;
  ASSERT_EQ(TextFailure::NONE, ParseNumber<Form>(text, out).failure) << text;
  ASSERT_EQ(expected, out) << text;
}

template<typename Form, typename T>
void CheckFailure(std::string_view text, TextFailure failure) {
  T out = 0;
  ASSERT_EQ(failure, ParseNumber<Form>(text, out).failure) << text;
}

// A leading space forces the full parser without changing the number.
template<size_t Limit>
std::string_view PaddedInput(std::mt19937_64& random, std::string_view alphabet,
                             char (&padded)[Limit]) {
  const auto length = random() % Limit;
  padded[0] = ' ';
  for (idx_t i = 0; i < length; ++i) {
    padded[i + 1] = alphabet[random() % alphabet.size()];
  }
  return {padded, length + 1};
}

template<typename Form>
TextParsed ParseInteger(const ParseBuffer& input, auto& out) {
  return TextParse::Integer<Form>(input.bytes, input.size, input.Limit(), out);
}

template<typename Form>
TextParsed ParseFloat(const ParseBuffer& input, auto& out,
                      char separator = '.') {
  return TextParse::Float<Form>(input.bytes, input.size, input.Limit(),
                                separator, out);
}

TEST(TextParseTest, DuckDBIntegers) {
  CheckNumber<TextForm::DuckDB, int32_t>("0", 0);
  CheckNumber<TextForm::DuckDB, int32_t>("-0", 0);
  CheckNumber<TextForm::DuckDB, int32_t>("+5", 5);
  CheckNumber<TextForm::DuckDB, int32_t>(" \t12\n ", 12);
  CheckNumber<TextForm::DuckDB, int32_t>("007", 7);
  CheckNumber<TextForm::DuckDB, int32_t>("1_000", 1000);
  CheckNumber<TextForm::DuckDB, int32_t>("0x1F", 31);
  CheckNumber<TextForm::DuckDB, int32_t>(" 0X1f", 31);
  CheckNumber<TextForm::DuckDB, int32_t>("0x1_F", 31);
  CheckNumber<TextForm::DuckDB, int32_t>("0b101", 5);
  CheckNumber<TextForm::DuckDB, int32_t>("0x_1", 1);
  CheckNumber<TextForm::DuckDB, int32_t>("0x10 ", 16);
  CheckNumber<TextForm::DuckDB, int32_t>("-0x10", -16);
  CheckNumber<TextForm::DuckDB, int32_t>("+0x10", 16);
  CheckNumber<TextForm::DuckDB, int32_t>("0o17", 15);
  CheckNumber<TextForm::DuckDB, int32_t>("-0x80000000",
                                         std::numeric_limits<int32_t>::min());
  CheckNumber<TextForm::DuckDB, int32_t>("1.4", 1);
  CheckNumber<TextForm::DuckDB, int32_t>("1.5", 2);
  CheckNumber<TextForm::DuckDB, int32_t>("-1.5", -2);
  CheckNumber<TextForm::DuckDB, int32_t>("1.", 1);
  CheckNumber<TextForm::DuckDB, int32_t>(".5", 1);
  CheckNumber<TextForm::DuckDB, int32_t>("1e3", 1000);
  CheckNumber<TextForm::DuckDB, int32_t>("1E3 ", 1000);
  CheckNumber<TextForm::DuckDB, int32_t>("1_000.5", 1001);
  CheckNumber<TextForm::DuckDB, int32_t>("2147483647", 2147483647);
  CheckNumber<TextForm::DuckDB, int32_t>("-2147483648",
                                         std::numeric_limits<int32_t>::min());
  CheckNumber<TextForm::DuckDB, int64_t>("9223372036854775807",
                                         std::numeric_limits<int64_t>::max());
  CheckNumber<TextForm::DuckDB, int64_t>("-9223372036854775808",
                                         std::numeric_limits<int64_t>::min());
  CheckNumber<TextForm::DuckDB, int8_t>("-128.4", -128);
  CheckNumber<TextForm::DuckDB, uint32_t>("-0", 0);
  CheckNumber<TextForm::DuckDB, uint32_t>("-00", 0);
  CheckNumber<TextForm::DuckDB, uint32_t>("4294967295", 4294967295U);
  CheckNumber<TextForm::DuckDB, uint64_t>("18446744073709551615",
                                          std::numeric_limits<uint64_t>::max());
  for (const std::string_view text :
       {"",     " ",   "-",  "+",  "- ",   "+ ",   "_1",     "1_",
        "1__0", "1 2", "1x", "0x", "0x_",  "0x1_", "- 0x10", "--0x10",
        "0o8",  "0b2", ".",  "e5", "1_.5", "1 .5"}) {
    CheckFailure<TextForm::DuckDB, int32_t>(text, TextFailure::SYNTAX);
  }
  CheckFailure<TextForm::DuckDB, int32_t>("2147483648", TextFailure::RANGE);
  CheckFailure<TextForm::DuckDB, int32_t>("-2147483649", TextFailure::RANGE);
  CheckFailure<TextForm::DuckDB, int32_t>("0x80000000", TextFailure::RANGE);
  CheckFailure<TextForm::DuckDB, int8_t>("1000.0", TextFailure::RANGE);
  CheckNumber<TextForm::DuckDB, int8_t>("1584.92e-2", 16);
  CheckFailure<TextForm::DuckDB, int8_t>("-128.5", TextFailure::RANGE);
  CheckFailure<TextForm::DuckDB, int8_t>("1e30", TextFailure::RANGE);
  CheckFailure<TextForm::DuckDB, int8_t>("1.2.3", TextFailure::SYNTAX);
  CheckFailure<TextForm::DuckDB, uint32_t>("-1", TextFailure::RANGE);
  CheckFailure<TextForm::DuckDB, uint32_t>("-", TextFailure::SYNTAX);
  CheckFailure<TextForm::DuckDB, uint32_t>("-0.0", TextFailure::SYNTAX);
  CheckFailure<TextForm::DuckDB, uint32_t>("4294967296", TextFailure::RANGE);
}

TEST(TextParseTest, StrictDuckDBIntegers) {
  CheckNumber<TextForm::DuckDBStrict, int32_t>("0", 0);
  CheckNumber<TextForm::DuckDBStrict, int32_t>("-007", -7);
  CheckNumber<TextForm::DuckDBStrict, int32_t>(" 12 ", 12);
  CheckNumber<TextForm::DuckDBStrict, int32_t>("0x1F", 31);
  CheckNumber<TextForm::DuckDBStrict, int32_t>("0x1_F", 31);
  for (const std::string_view text :
       {"+5", "007", "00", "1_000", "1.5", "1.", "1e3", "- ", "-0x10", "0o17",
        "0x_1", "0x10 "}) {
    CheckFailure<TextForm::DuckDBStrict, int32_t>(text, TextFailure::SYNTAX);
  }
  CheckFailure<TextForm::DuckDBStrict, int32_t>("2147483648",
                                                TextFailure::RANGE);
}

TEST(TextParseTest, PostgresIntegers) {
  CheckNumber<TextForm::Postgres, int32_t>("+5", 5);
  CheckNumber<TextForm::Postgres, int32_t>("\t 12 \r\n", 12);
  CheckNumber<TextForm::Postgres, int32_t>("007", 7);
  CheckNumber<TextForm::Postgres, int32_t>("0x1F", 31);
  CheckNumber<TextForm::Postgres, int32_t>("-0x1F", -31);
  CheckNumber<TextForm::Postgres, int32_t>("+0x1F ", 31);
  CheckNumber<TextForm::Postgres, int32_t>("0o17", 15);
  CheckNumber<TextForm::Postgres, int32_t>("0B101", 5);
  CheckNumber<TextForm::Postgres, int32_t>("0x_1F", 31);
  CheckNumber<TextForm::Postgres, int32_t>("1_000", 1000);
  CheckNumber<TextForm::Postgres, int32_t>("-2147483648",
                                           std::numeric_limits<int32_t>::min());
  CheckNumber<TextForm::Postgres, int64_t>("-0x8000000000000000",
                                           std::numeric_limits<int64_t>::min());
  CheckNumber<TextForm::Postgres, int16_t>("-32768", -32768);
  CheckNumber<TextForm::Postgres, uint32_t>("-0", 0);
  for (const std::string_view text :
       {"", " ", "-", "- ", "_1", "1_", "1__0", "1.5", "1.", ".5", "1e3", "abc",
        "0x", "0x1G", "1 2", "0o8"}) {
    CheckFailure<TextForm::Postgres, int32_t>(text, TextFailure::SYNTAX);
  }
  CheckFailure<TextForm::Postgres, int32_t>("2147483648", TextFailure::RANGE);
  CheckFailure<TextForm::Postgres, int32_t>("-2147483649", TextFailure::RANGE);
  CheckFailure<TextForm::Postgres, int16_t>("32768", TextFailure::RANGE);
  CheckFailure<TextForm::Postgres, int64_t>("0x8000000000000000",
                                            TextFailure::RANGE);
  CheckFailure<TextForm::Postgres, int64_t>("99999999999999999999",
                                            TextFailure::RANGE);
  CheckFailure<TextForm::Postgres, uint32_t>("-1", TextFailure::RANGE);
}

TEST(TextParseTest, FastAndFullIntegerParsersAgree) {
  std::mt19937_64 random{20261203};
  constexpr std::string_view kAlphabet = "0000012345678999--+._ exXbBo";
  for (idx_t round = 0; round < 300000; ++round) {
    char bytes[20];
    const auto padded = PaddedInput(random, kAlphabet, bytes);
    const auto text = padded.substr(1);
    const ParseBuffer fast_input{text};
    const ParseBuffer full_input{padded};
    int64_t fast = 0;
    int64_t full = 0;
    uint32_t fast_unsigned = 0;
    uint32_t full_unsigned = 0;
    ASSERT_EQ(ParseInteger<TextForm::Postgres>(full_input, full).failure,
              ParseInteger<TextForm::Postgres>(fast_input, fast).failure)
      << text;
    ASSERT_EQ(full, fast) << text;
    ASSERT_EQ(ParseInteger<TextForm::DuckDB>(full_input, full).Ok(),
              ParseInteger<TextForm::DuckDB>(fast_input, fast).Ok())
      << text;
    ASSERT_EQ(full, fast) << text;
    ASSERT_EQ(ParseInteger<TextForm::DuckDBStrict>(full_input, full).Ok(),
              ParseInteger<TextForm::DuckDBStrict>(fast_input, fast).Ok())
      << text;
    ASSERT_EQ(full, fast) << text;
    ASSERT_EQ(
      ParseInteger<TextForm::Postgres>(full_input, full_unsigned).failure,
      ParseInteger<TextForm::Postgres>(fast_input, fast_unsigned).failure)
      << text;
    ASSERT_EQ(full_unsigned, fast_unsigned) << text;
    ASSERT_EQ(ParseInteger<TextForm::DuckDB>(full_input, full_unsigned).Ok(),
              ParseInteger<TextForm::DuckDB>(fast_input, fast_unsigned).Ok())
      << text;
    ASSERT_EQ(full_unsigned, fast_unsigned) << text;
  }
}

TEST(TextParseTest, EverySigned16BitIntegerRoundTrips) {
  for (int32_t value = std::numeric_limits<int16_t>::min();
       value <= std::numeric_limits<int16_t>::max(); ++value) {
    const auto text = absl::StrCat(value);
    const auto expected = static_cast<int16_t>(value);
    CheckNumber<TextForm::Postgres, int16_t>(text, expected);
    CheckNumber<TextForm::DuckDB, int16_t>(text, expected);
    CheckNumber<TextForm::DuckDBStrict, int16_t>(text, expected);
  }
  CheckFailure<TextForm::Postgres, int16_t>("-32769", TextFailure::RANGE);
  CheckFailure<TextForm::DuckDB, int16_t>("32768", TextFailure::RANGE);
}

TEST(TextParseTest, FloatingPointValuesInEachForm) {
  CheckNumber<TextForm::DuckDB, double>("1.5", 1.5);
  CheckNumber<TextForm::DuckDB, double>("+1.5", 1.5);
  CheckNumber<TextForm::DuckDB, double>(" 1.5 ", 1.5);
  CheckNumber<TextForm::DuckDB, double>("1_000.5", 1000.5);
  CheckNumber<TextForm::DuckDB, double>("1.5e-3", 1.5e-3);
  CheckNumber<TextForm::DuckDB, double>(
    "-inf", -std::numeric_limits<double>::infinity());
  CheckNumber<TextForm::DuckDB, double>(
    "1e400", std::numeric_limits<double>::infinity());
  CheckNumber<TextForm::DuckDB, float>("0.25", 0.25F);
  for (const std::string_view text :
       {"", " ", "_1", "1__0", "1.5x", "1.5 _", "+-1x"}) {
    CheckFailure<TextForm::DuckDB, double>(text, TextFailure::SYNTAX);
  }

  CheckNumber<TextForm::DuckDBStrict, double>(" 2.5", 2.5);
  CheckNumber<TextForm::DuckDBStrict, double>("0.5", 0.5);
  for (const std::string_view text : {"+1.5", "01.5", "1.5 ", "1_0"}) {
    CheckFailure<TextForm::DuckDBStrict, double>(text, TextFailure::SYNTAX);
  }

  CheckNumber<TextForm::Postgres, double>("+1.5", 1.5);
  CheckNumber<TextForm::Postgres, double>("  -2.5 \n", -2.5);
  CheckNumber<TextForm::Postgres, double>("01.5", 1.5);
  CheckNumber<TextForm::Postgres, double>(
    "Infinity", std::numeric_limits<double>::infinity());
  CheckNumber<TextForm::Postgres, double>(
    "-Infinity", -std::numeric_limits<double>::infinity());
  CheckNumber<TextForm::Postgres, double>(
    "+inf", std::numeric_limits<double>::infinity());
  CheckNumber<TextForm::Postgres, float>("3.5", 3.5F);
  double nan = 0;
  ASSERT_TRUE(ParseFloat<TextForm::Postgres>(ParseBuffer{"NaN"}, nan).Ok());
  ASSERT_TRUE(std::isnan(nan));
  for (const std::string_view text :
       {"", " ", "1_0", "1.5x", "+-1", "--1", "1 2"}) {
    CheckFailure<TextForm::Postgres, double>(text, TextFailure::SYNTAX);
  }
  CheckFailure<TextForm::Postgres, double>("1e400", TextFailure::RANGE);
  CheckFailure<TextForm::Postgres, float>("1e40", TextFailure::RANGE);
  double comma = 0;
  ASSERT_TRUE(
    ParseFloat<TextForm::DuckDB>(ParseBuffer{"1,25"}, comma, ',').Ok());
  ASSERT_EQ(1.25, comma);

  CheckNumber<TextForm::Json, double>("-0.5e2", -50.0);
  CheckNumber<TextForm::Json, double>("123456789012345678901234567890",
                                      123456789012345678901234567890.0);
  CheckNumber<TextForm::Json, double>("0", 0.0);
  CheckNumber<TextForm::Json, double>("1e400",
                                      std::numeric_limits<double>::infinity());
  CheckNumber<TextForm::Json, double>("-1e400",
                                      -std::numeric_limits<double>::infinity());
  for (const std::string_view text :
       {"", " 1", "1 ", "+1", "01", ".5", "1.", "inf", "NaN", "1_0"}) {
    CheckFailure<TextForm::Json, double>(text, TextFailure::SYNTAX);
  }
}

TEST(TextParseTest, FastAndFullFloatParsersAgree) {
  std::mt19937_64 random{42};
  constexpr std::string_view kAlphabet = "00000123456789--+.e_";
  for (idx_t round = 0; round < 200000; ++round) {
    char bytes[18];
    const auto padded = PaddedInput(random, kAlphabet, bytes);
    const auto text = padded.substr(1);
    const ParseBuffer fast_input{text};
    const ParseBuffer full_input{padded};
    double fast = 0;
    double full = 0;
    ASSERT_EQ(ParseFloat<TextForm::Postgres>(full_input, full).Ok(),
              ParseFloat<TextForm::Postgres>(fast_input, fast).Ok())
      << text;
    ASSERT_TRUE(std::isnan(fast) ? std::isnan(full) : fast == full) << text;
    ASSERT_EQ(ParseFloat<TextForm::DuckDB>(full_input, full).Ok(),
              ParseFloat<TextForm::DuckDB>(fast_input, fast).Ok())
      << text;
    ASSERT_TRUE(std::isnan(fast) ? std::isnan(full) : fast == full) << text;
    ASSERT_EQ(ParseFloat<TextForm::DuckDBStrict>(full_input, full).Ok(),
              ParseFloat<TextForm::DuckDBStrict>(fast_input, fast).Ok())
      << text;
    ASSERT_TRUE(std::isnan(fast) ? std::isnan(full) : fast == full) << text;
  }
}

TEST(TextParseTest, DecimalsWithAndWithoutTheFastPath) {
  const auto parse = [](std::string_view text, uint8_t width, uint8_t scale,
                        auto& out, char separator) {
    const ParseBuffer buffer{text};
    return TextParse::Decimal(buffer.bytes, buffer.size, buffer.Limit(),
                              separator, width, scale, out);
  };
  int64_t out = 0;
  ASSERT_TRUE(parse("1.25", 4, 2, out, '.').Ok());
  ASSERT_EQ(125, out);
  ASSERT_TRUE(parse("-0.5", 4, 2, out, '.').Ok());
  ASSERT_EQ(-50, out);
  ASSERT_TRUE(parse("12.345", 4, 2, out, '.').Ok());
  ASSERT_EQ(1235, out);
  ASSERT_TRUE(parse(" 007.5 ", 4, 1, out, '.').Ok());
  ASSERT_EQ(75, out);
  ASSERT_TRUE(parse("1e2", 5, 1, out, '.').Ok());
  ASSERT_EQ(1000, out);
  ASSERT_TRUE(parse("0x10", 4, 2, out, '.').Ok());
  ASSERT_EQ(1600, out);
  ASSERT_TRUE(parse("1,5", 4, 2, out, ',').Ok());
  ASSERT_EQ(150, out);
  ASSERT_TRUE(parse("99999999999999.9999", 18, 4, out, '.').Ok());
  ASSERT_EQ(999999999999999999LL, out);
  ASSERT_FALSE(parse("123.4", 4, 2, out, '.').Ok());
  ASSERT_FALSE(parse("1.2.3", 4, 2, out, '.').Ok());
  ASSERT_FALSE(parse("", 4, 2, out, '.').Ok());
  const auto failure = [&](std::string_view text, uint8_t width,
                           uint8_t scale) {
    int32_t value = 0;
    return parse(text, width, scale, value, '.').failure;
  };
  ASSERT_EQ(TextFailure::RANGE, failure("123.4", 4, 2));
  ASSERT_EQ(TextFailure::RANGE, failure(" -1e9 ", 9, 0));
  ASSERT_EQ(TextFailure::RANGE, failure("1_000.5", 3, 0));
  ASSERT_EQ(TextFailure::SYNTAX, failure("abc", 4, 2));
  ASSERT_EQ(TextFailure::SYNTAX, failure("1.2.3", 4, 2));
  ASSERT_EQ(TextFailure::SYNTAX, failure("0x", 4, 2));
  ASSERT_EQ(TextFailure::RANGE, failure("0xff", 4, 2));
  ASSERT_EQ(TextFailure::SYNTAX, failure("_1", 4, 2));
  ASSERT_EQ(TextFailure::SYNTAX, failure("", 4, 2));
  hugeint_t wide;
  ASSERT_TRUE(parse("-12345678901234567890.5", 30, 1, wide, '.').Ok());
  ASSERT_EQ(-(hugeint_t{1234567890123456789LL} * hugeint_t{100} + hugeint_t{5}),
            wide);
}

template<typename Form>
TextParsed ParseDate(std::string_view text, date_t& out) {
  const ParseBuffer buffer{text};
  return TextParse::Temporal<Form>(buffer.bytes, buffer.size, out);
}

TEST(TextParseTest, DatesInEachForm) {
  date_t out;
  const auto expected = Date::FromDate(2024, 2, 29);
  for (const std::string_view text :
       {"2024-02-29", " 2024-02-29 ", "2024-02-29 10:00:00",
        "2024-02-29T23:59:59.5"}) {
    SCOPED_TRACE(text);
    ASSERT_TRUE(ParseDate<TextForm::Postgres>(text, out).Ok());
    ASSERT_EQ(expected, out);
    ASSERT_TRUE(ParseDate<TextForm::DuckDB>(text, out).Ok());
    ASSERT_EQ(expected, out);
  }
  ASSERT_TRUE(ParseDate<TextForm::DuckDBStrict>("2024-02-29", out).Ok());
  ASSERT_EQ(expected, out);
  ASSERT_EQ(
    TextFailure::SYNTAX,
    ParseDate<TextForm::DuckDBStrict>("2024-02-29 10:00:00", out).failure);
  ASSERT_EQ(TextFailure::RANGE,
            ParseDate<TextForm::Postgres>("2023-02-29", out).failure);
  ASSERT_EQ(TextFailure::RANGE,
            ParseDate<TextForm::DuckDB>("2100-02-29", out).failure);
  ASSERT_TRUE(ParseDate<TextForm::DuckDB>("2000-02-29", out).Ok());
  ASSERT_EQ(TextFailure::SYNTAX,
            ParseDate<TextForm::DuckDB>("2024-02-29 garbage", out).failure);
  ASSERT_EQ(TextFailure::SYNTAX,
            ParseDate<TextForm::Postgres>("garbage", out).failure);
  ASSERT_TRUE(ParseDate<TextForm::Postgres>("infinity", out).Ok());
  ASSERT_EQ(date_t::infinity(), out);
  ASSERT_TRUE(ParseDate<TextForm::DuckDB>("-infinity", out).Ok());
  ASSERT_EQ(date_t::ninfinity(), out);
}

template<typename Form>
TextParsed ParseTimestamp(std::string_view text, timestamp_t& out) {
  const ParseBuffer buffer{text};
  return TextParse::Temporal<Form>(buffer.bytes, buffer.size, out);
}

TEST(TextParseTest, TimestampsAndTimesInEachForm) {
  timestamp_t out;
  const auto expected = Timestamp::FromDatetime(
    Date::FromDate(2024, 2, 29), Time::FromTime(23, 59, 59, 500000));
  for (const std::string_view text :
       {"2024-02-29 23:59:59.5", "2024-02-29T23:59:59.500000"}) {
    SCOPED_TRACE(text);
    ASSERT_TRUE(ParseTimestamp<TextForm::Postgres>(text, out).Ok());
    ASSERT_EQ(expected, out);
    ASSERT_TRUE(ParseTimestamp<TextForm::DuckDB>(text, out).Ok());
    ASSERT_EQ(expected, out);
    ASSERT_TRUE(ParseTimestamp<TextForm::DuckDBStrict>(text, out).Ok());
    ASSERT_EQ(expected, out);
  }
  ASSERT_TRUE(
    ParseTimestamp<TextForm::DuckDB>("2024-02-29 23:59:59.5+00", out).Ok());
  ASSERT_EQ(TextFailure::OFFSET, ParseTimestamp<TextForm::DuckDBStrict>(
                                   "2024-02-29 23:59:59.5+00", out)
                                   .failure);
  ASSERT_EQ(TextFailure::OFFSET,
            ParseTimestamp<TextForm::Postgres>("2024-02-29 23:59:59.5+00", out)
              .failure);
  ASSERT_EQ(expected, out);
  ASSERT_EQ(
    TextFailure::RANGE,
    ParseTimestamp<TextForm::Postgres>("2023-02-29 10:00:00", out).failure);
  ASSERT_NE(
    TextFailure::NONE,
    ParseTimestamp<TextForm::DuckDB>("2024-02-29 25:00:00", out).failure);
  ASSERT_TRUE(ParseTimestamp<TextForm::Postgres>("infinity", out).Ok());
  ASSERT_EQ(timestamp_t::infinity(), out);

  const auto time = [](std::string_view text, auto form, dtime_t& value) {
    const ParseBuffer buffer{text};
    return TextParse::Temporal<decltype(form)>(buffer.bytes, buffer.size,
                                               value);
  };
  dtime_t clock;
  ASSERT_TRUE(time("10:11:12.5", TextForm::Postgres{}, clock).Ok());
  ASSERT_EQ(Time::FromTime(10, 11, 12, 500000), clock);
  ASSERT_TRUE(time("10:11:12.5+02", TextForm::Postgres{}, clock).Ok());
  ASSERT_EQ(Time::FromTime(10, 11, 12, 500000), clock);
  ASSERT_TRUE(time("10:11:12", TextForm::DuckDB{}, clock).Ok());
  ASSERT_EQ(Time::FromTime(10, 11, 12, 0), clock);
  ASSERT_EQ(TextFailure::SYNTAX,
            time("10:61:00", TextForm::DuckDB{}, clock).failure);
  ASSERT_EQ(TextFailure::SYNTAX,
            time("garbage", TextForm::Postgres{}, clock).failure);
  ASSERT_TRUE(time("23:59:59.999999", TextForm::DuckDBStrict{}, clock).Ok());
  ASSERT_EQ(Time::FromTime(23, 59, 59, 999999), clock);
  ASSERT_TRUE(time("10:11:12.1234567", TextForm::DuckDB{}, clock).Ok());
  ASSERT_EQ(Time::FromTime(10, 11, 12, 123456), clock);
  ASSERT_TRUE(time("24:00:00", TextForm::Postgres{}, clock).Ok());
  ASSERT_EQ(Interval::MICROS_PER_DAY, clock.value);
}

TEST(TextParseTest, InvalidMonthsHaveADistinctFailure) {
  date_t date;
  timestamp_t stamp;
  ASSERT_EQ(TextFailure::MONTH,
            ParseDate<TextForm::Postgres>("2024-00-01", date).failure);
  ASSERT_EQ(TextFailure::MONTH,
            ParseDate<TextForm::DuckDB>("2024-13-01", date).failure);
  ASSERT_EQ(TextFailure::MONTH,
            ParseDate<TextForm::DuckDBStrict>("2024-13-01", date).failure);
  ASSERT_EQ(TextFailure::RANGE,
            ParseDate<TextForm::Postgres>("2024-02-30", date).failure);
  ASSERT_EQ(TextFailure::SYNTAX,
            ParseDate<TextForm::Postgres>("2024-02", date).failure);
  ASSERT_EQ(TextFailure::MONTH,
            ParseDate<TextForm::Postgres>("2024-13-01 10:00:00", date).failure);
  ASSERT_EQ(
    TextFailure::MONTH,
    ParseTimestamp<TextForm::Postgres>("2024-13-01 10:00:00", stamp).failure);
  ASSERT_EQ(
    TextFailure::RANGE,
    ParseTimestamp<TextForm::DuckDB>("2024-02-30 10:00:00", stamp).failure);
  ASSERT_EQ(
    TextFailure::NONE,
    ParseTimestamp<TextForm::DuckDB>("2024-02-28 10:00:00", stamp).failure);
}

TEST(TextParseTest, WideIntegersInEachForm) {
  constexpr auto kMax = NumericLimits<hugeint_t>::Maximum();
  constexpr auto kMin = NumericLimits<hugeint_t>::Minimum();
  CheckNumber<TextForm::Postgres, hugeint_t>(
    "170141183460469231731687303715884105727", kMax);
  CheckNumber<TextForm::DuckDB, hugeint_t>(
    "-170141183460469231731687303715884105728", kMin);
  CheckNumber<TextForm::DuckDBStrict, hugeint_t>(
    "-170141183460469231731687303715884105728", kMin);
  CheckNumber<TextForm::Postgres, hugeint_t>(" +0x7F ", hugeint_t{127});
  CheckNumber<TextForm::Postgres, hugeint_t>("-1_000", hugeint_t{-1000});
  CheckNumber<TextForm::DuckDB, hugeint_t>("12", hugeint_t{12});
  CheckNumber<TextForm::DuckDB, hugeint_t>("1.5", hugeint_t{2});
  CheckNumber<TextForm::DuckDB, hugeint_t>(
    "1e20", hugeint_t{100000000000000000LL} * hugeint_t{1000});
  CheckNumber<TextForm::DuckDB, uhugeint_t>(
    "340282366920938463463374607431768211455",
    NumericLimits<uhugeint_t>::Maximum());
  CheckNumber<TextForm::DuckDB, uhugeint_t>("-0", uhugeint_t{0});
  CheckFailure<TextForm::Postgres, hugeint_t>(
    "170141183460469231731687303715884105728", TextFailure::RANGE);
  CheckFailure<TextForm::Postgres, hugeint_t>(
    "-170141183460469231731687303715884105729", TextFailure::RANGE);
  CheckFailure<TextForm::DuckDB, uhugeint_t>(
    "340282366920938463463374607431768211456", TextFailure::RANGE);
  CheckFailure<TextForm::Postgres, uhugeint_t>("-1", TextFailure::RANGE);
  CheckFailure<TextForm::DuckDBStrict, hugeint_t>("1.5", TextFailure::SYNTAX);
  CheckFailure<TextForm::Postgres, hugeint_t>("1.5", TextFailure::SYNTAX);
  CheckFailure<TextForm::Postgres, hugeint_t>("abc", TextFailure::SYNTAX);
}

TEST(TextParseTest, NumericPrefixesStopAfterTheNumber) {
  const auto integer = [](std::string_view text, int64_t& out) {
    return TextParse::IntegerPrefix(text.data(), text.size(), out);
  };
  int64_t value = 0;
  auto parsed = integer("  -42,7)", value);
  ASSERT_TRUE(parsed.Ok());
  ASSERT_EQ(-42, value);
  ASSERT_EQ(5, parsed.position);
  parsed = integer("+7 8", value);
  ASSERT_TRUE(parsed.Ok());
  ASSERT_EQ(7, value);
  ASSERT_EQ(2, parsed.position);
  ASSERT_EQ(1, integer("0x10", value).position);
  ASSERT_EQ(0, value);
  ASSERT_EQ(1, integer("1_0", value).position);
  ASSERT_EQ(TextFailure::SYNTAX, integer(",", value).failure);
  ASSERT_EQ(TextFailure::SYNTAX, integer("", value).failure);
  parsed = integer("99999999999999999999,", value);
  ASSERT_EQ(TextFailure::RANGE, parsed.failure);
  ASSERT_EQ(20, parsed.position);
  int16_t small = 0;
  ASSERT_TRUE(TextParse::IntegerPrefix("-32768 1", 8, small).Ok());
  ASSERT_EQ(-32768, small);
  ASSERT_EQ(TextFailure::RANGE,
            TextParse::IntegerPrefix("32768", 5, small).failure);
  uint16_t offset = 0;
  ASSERT_TRUE(TextParse::IntegerPrefix("-0)", 3, offset).Ok());
  ASSERT_EQ(TextFailure::RANGE,
            TextParse::IntegerPrefix("-1)", 3, offset).failure);

  const auto real = [](std::string_view text, double& out) {
    return TextParse::FloatPrefix(text.data(), text.size(), out);
  };
  double number = 0;
  parsed = real("1.5,2", number);
  ASSERT_TRUE(parsed.Ok());
  ASSERT_EQ(1.5, number);
  ASSERT_EQ(3, parsed.position);
  parsed = real("+2e3)", number);
  ASSERT_TRUE(parsed.Ok());
  ASSERT_EQ(2000, number);
  ASSERT_EQ(4, parsed.position);
  parsed = real("-Infinity ", number);
  ASSERT_TRUE(parsed.Ok());
  ASSERT_EQ(-std::numeric_limits<double>::infinity(), number);
  parsed = real("1e400,", number);
  ASSERT_EQ(TextFailure::RANGE, parsed.failure);
  ASSERT_EQ(5, parsed.position);
  ASSERT_EQ(TextFailure::SYNTAX, real("x", number).failure);
}

template<typename Form>
TextParsed ParseBlob(std::string_view text, std::string& out) {
  idx_t capacity = 0;
  if constexpr (std::is_same_v<Form, TextForm::Postgres>) {
    capacity = TextParse::BlobCapacity<Form>(text.data(), text.size());
  } else {
    const auto sized =
      TextParse::BlobSize<Form>(text.data(), text.size(), capacity);
    if (!sized.Ok()) {
      return sized;
    }
  }
  idx_t written = 0;
  TextParsed parsed;
  out.resize_and_overwrite(capacity, [&](char* bytes, size_t) {
    parsed = TextParse::Blob<Form>(text.data(), text.size(), bytes, written);
    return parsed.Ok() ? written : 0;
  });
  // Only DuckDB promises an exact size. PostgreSQL may skip whitespace.
  if constexpr (std::is_same_v<Form, TextForm::DuckDB>) {
    EXPECT_EQ(capacity, written) << text;
  }
  return parsed;
}

TEST(TextParseTest, PostgresAndDuckDBBlobs) {
  std::string out;
  ASSERT_TRUE(ParseBlob<TextForm::Postgres>("\\x41 42\n4a", out).Ok());
  ASSERT_EQ("ABJ", out);
  ASSERT_TRUE(ParseBlob<TextForm::Postgres>("\\x", out).Ok());
  ASSERT_TRUE(out.empty());
  ASSERT_TRUE(ParseBlob<TextForm::Postgres>("a\\\\b\\101\\377", out).Ok());
  ASSERT_EQ(std::string_view{"a\\bA\xff"}, out);
  auto parsed = ParseBlob<TextForm::Postgres>("\\x4G", out);
  ASSERT_EQ(TextFailure::HEX_DIGIT, parsed.failure);
  ASSERT_EQ(3, parsed.position);
  parsed = ParseBlob<TextForm::Postgres>("\\x41 z", out);
  ASSERT_EQ(TextFailure::HEX_DIGIT, parsed.failure);
  ASSERT_EQ(5, parsed.position);
  parsed = ParseBlob<TextForm::Postgres>("\\x414", out);
  ASSERT_EQ(TextFailure::ODD_DIGITS, parsed.failure);
  ASSERT_EQ(4, parsed.position);
  ASSERT_EQ(TextFailure::ESCAPE,
            ParseBlob<TextForm::Postgres>("a\\9", out).failure);
  ASSERT_EQ(TextFailure::ESCAPE,
            ParseBlob<TextForm::Postgres>("\\400", out).failure);
  ASSERT_EQ(TextFailure::ESCAPE,
            ParseBlob<TextForm::Postgres>("\\08", out).failure);

  ASSERT_TRUE(ParseBlob<TextForm::DuckDB>("a\\x41\\xFFz", out).Ok());
  ASSERT_EQ(std::string_view{"aA\xffz"}, out);
  ASSERT_EQ(TextFailure::ESCAPE,
            ParseBlob<TextForm::DuckDB>("\\\\x41", out).failure);
  parsed = ParseBlob<TextForm::DuckDB>("ab\\x4", out);
  ASSERT_EQ(TextFailure::UNTERMINATED, parsed.failure);
  ASSERT_EQ(2, parsed.position);
  parsed = ParseBlob<TextForm::DuckDB>("a\\xZZ", out);
  ASSERT_EQ(TextFailure::ESCAPE, parsed.failure);
  ASSERT_EQ(1, parsed.position);
  parsed = ParseBlob<TextForm::DuckDB>("a\xc3\xa9", out);
  ASSERT_EQ(TextFailure::NON_ASCII, parsed.failure);
  ASSERT_EQ(1, parsed.position);
}

TEST(TextParseTest, NanosecondTimesAndCoarseTimestamps) {
  const ParseBuffer time{"10:11:12.123456789+02"};
  dtime_ns_t nanos;
  ASSERT_TRUE(
    TextParse::Temporal<TextForm::Postgres>(time.bytes, time.size, nanos).Ok());
  ASSERT_EQ((((10 * 60 + 11) * 60 + 12) * 1000000000LL + 123456789),
            nanos.value);
  ASSERT_TRUE(
    TextParse::Temporal<TextForm::DuckDB>(time.bytes, time.size, nanos).Ok());
  const ParseBuffer stamp{"2024-02-29 23:59:59.987654321"};
  timestamp_ns_t ns;
  ASSERT_TRUE(
    TextParse::Temporal<TextForm::Postgres>(stamp.bytes, stamp.size, ns).Ok());
  ASSERT_EQ(987654321, ns.value % 1000000000LL);
  timestamp_ms_t ms;
  ASSERT_TRUE(
    TextParse::Temporal<TextForm::DuckDB>(stamp.bytes, stamp.size, ms).Ok());
  timestamp_sec_t sec;
  ASSERT_TRUE(
    TextParse::Temporal<TextForm::DuckDBStrict>(stamp.bytes, stamp.size, sec)
      .Ok());
  ASSERT_EQ(sec.value, (ms.value + 500) / 1000);
}

}  // namespace
