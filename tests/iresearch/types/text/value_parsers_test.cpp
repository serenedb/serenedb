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

#include <absl/strings/str_format.h>
#include <fast_float/fast_float.h>

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <random>
#include <string>
#include <string_view>
#include <system_error>

#include "iresearch/types/date.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/timestamp.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::date_t;
using duckdb::dtime_t;
using duckdb::idx_t;
using duckdb::timestamp_t;

struct DoubleInput {
  explicit DoubleInput(std::string_view text) : size{text.size()} {
    // The short-number path can read a word beyond the last digit.
    std::memcpy(buffer, text.data(), size);
    std::memset(buffer + size, 0, sizeof(buffer) - size);
  }

  bool Fast(double& out) const {
    return duckdb::FastDouble(buffer, size, buffer + sizeof(buffer), out, '.');
  }

  bool Full(double& out) const {
    return duckdb::TextParse::Float<duckdb::TextForm::DuckDB>(
             buffer, size, buffer + sizeof(buffer), '.', out)
      .Ok();
  }

  size_t size;
  char buffer[64];
};

void CheckDouble(std::string_view text, bool require_fast) {
  const DoubleInput input{text};
  double expected = 0;
  const auto parsed =
    fast_float::from_chars(text.data(), text.data() + text.size(), expected);
  ASSERT_EQ(parsed.ec, std::errc{}) << text;
  const auto bits = std::bit_cast<uint64_t>(expected);
  if (!require_fast) {
    double full = 0;
    ASSERT_TRUE(input.Full(full)) << text;
    ASSERT_EQ(std::bit_cast<uint64_t>(full), bits) << text;
  }
  double fast = 0;
  const bool accepted = input.Fast(fast);
  if (require_fast) {
    ASSERT_TRUE(accepted) << text;
  }
  if (accepted) {
    ASSERT_EQ(std::bit_cast<uint64_t>(fast), bits) << text;
  }
}

constexpr uint32_t kPowers[] = {1, 10, 100, 1000, 10000, 100000, 1000000};

TEST(ValueParsersTest, ShortDecimalsMatchFastFloatBitForBit) {
  std::mt19937_64 rng{42};
  char mantissa[15];
  std::string text;
  text.reserve(sizeof(mantissa) + 2);
  for (size_t digits = 1; digits <= sizeof(mantissa); ++digits) {
    for (uint32_t round = 0; round < 4'000; ++round) {
      for (size_t i = 0; i < digits; ++i) {
        mantissa[i] = static_cast<char>('0' + rng() % 10);
      }
      const auto integer_digits = 1 + rng() % digits;
      text.clear();
      if (round % 3 == 0) {
        text += '-';
      }
      text.append(mantissa, integer_digits);
      if (integer_digits < digits) {
        text += '.';
        text.append(mantissa + integer_digits, digits - integer_digits);
      }
      CheckDouble(text, true);
    }
  }
  for (auto input :
       {"0", "-0", "0.0", "-0.0", "0.1", "0.000000000000001", "999999999999999",
        "99999999999999.9", "1.5", "9007199254740991", "123456789012345.6"}) {
    CheckDouble(input, false);
  }
}

TEST(ValueParsersTest, FullParserHandlesDoublesOutsideTheFastPath) {
  for (auto text : {"", "-", ".5", "5.", "+1.5", "1e5", "1.5e-3", " 1.5",
                    "1.5 ", "1,5", "1234567890123456", "1_000.5", "inf"}) {
    double fast = 0;
    EXPECT_FALSE(DoubleInput{text}.Fast(fast)) << text;
  }
  double out = 0;
  ASSERT_TRUE(DoubleInput{"1_000.5"}.Full(out));
  EXPECT_EQ(out, 1000.5);
  ASSERT_TRUE(DoubleInput{" 2.5 "}.Full(out));
  EXPECT_EQ(out, 2.5);
  ASSERT_TRUE(DoubleInput{"1.5e-3"}.Full(out));
  EXPECT_EQ(out, 1.5e-3);
  for (auto text : {"1__0", "_1", "1.5 _", "1.5x"}) {
    EXPECT_FALSE(DoubleInput{text}.Full(out)) << text;
  }
}

TEST(ValueParsersTest, IsoDatesMatchTheCalendar) {
  uint32_t fast_dates = 0;
  for (int32_t year = 1; year <= 9999; ++year) {
    for (int32_t month = 1; month <= 12; ++month) {
      for (int32_t day = 1; day <= 31; ++day) {
        char buffer[16];
        absl::SNPrintF(buffer, sizeof(buffer), "%04d-%02d-%02d", year, month,
                       day);
        date_t expected;
        const bool valid =
          duckdb::Date::TryFromDate(year, month, day, expected);
        date_t fast;
        ASSERT_EQ(duckdb::FastDate(buffer, 10, fast), valid) << buffer;
        if (valid) {
          ASSERT_EQ(fast, expected) << buffer;
          ++fast_dates;
        }
      }
    }
  }
  EXPECT_EQ(fast_dates, 3'652'059U);
  for (std::string_view text :
       {"0000-01-01", "2024-00-10", "2024-13-01", "2024-01-00", "2023-02-29",
        "2100-02-29", "2024/01/01", "2024-1-01", "20x4-01-01", "2024-01-011"}) {
    date_t fast;
    EXPECT_FALSE(duckdb::FastDate(text.data(), text.size(), fast)) << text;
  }
}

TEST(ValueParsersTest, IsoTimestampsMatchTheStrictParser) {
  std::mt19937_64 rng{42};
  for (uint32_t i = 0; i < 200'000; ++i) {
    const auto year = rng() % 9999 + 1;
    const auto month = rng() % 12 + 1;
    const auto day = rng() % 31 + 1;
    const auto clock = rng() % 86400;
    const auto digits = static_cast<int32_t>(rng() % 7);
    char buffer[48];
    auto size = absl::SNPrintF(
      buffer, sizeof(buffer), "%04d-%02d-%02d%c%02d:%02d:%02d", year, month,
      day, rng() % 2 ? ' ' : 'T', clock / 3600, clock / 60 % 60, clock % 60);
    if (digits > 0) {
      size += absl::SNPrintF(buffer + size, sizeof(buffer) - size, ".%0*d",
                             digits, rng() % kPowers[digits]);
    }
    timestamp_t expected;
    const bool valid = duckdb::Timestamp::TryConvertTimestamp(
                         buffer, size, expected, false, nullptr, true) ==
                       duckdb::TimestampCastResult::SUCCESS;
    timestamp_t fast;
    ASSERT_EQ(duckdb::FastTimestamp(buffer, size, fast), valid) << buffer;
    if (valid) {
      ASSERT_EQ(fast, expected) << buffer;
    }
  }
  for (std::string_view text :
       {"2024-01-01 24:00:00", "2024-01-01 23:60:00", "2024-01-01 23:59:60",
        "2024-01-01 23:59:59.1234567", "2024-01-01 23:59:59.",
        "2024-01-01 23:59", "2024-01-01x23:59:59", "2024-01-01 23-59-59",
        "2024-01-01 2a:59:59", "2024-01-01 23:59:59+02", "2024-02-30 10:00:00",
        "2024-01-01 23:59:59.12a"}) {
    timestamp_t fast;
    EXPECT_FALSE(duckdb::FastTimestamp(text.data(), text.size(), fast)) << text;
  }
}

TEST(ValueParsersTest, TheFastTimeReaderAgreesWithTheFullOne) {
  std::mt19937_64 rng{7};
  for (int i = 0; i < 20000; ++i) {
    const auto clock = rng() % 90000;
    const auto digits = static_cast<int32_t>(rng() % 7);
    char buffer[32];
    auto size = absl::SNPrintF(buffer, sizeof(buffer), "%02d:%02d:%02d",
                               clock / 3600, clock / 60 % 60, clock % 60);
    if (digits > 0) {
      size += absl::SNPrintF(buffer + size, sizeof(buffer) - size, ".%0*d",
                             digits, rng() % kPowers[digits]);
    }
    dtime_t expected;
    idx_t pos = 0;
    const bool valid = clock < 86400 && duckdb::Time::TryConvertTime(
                                          buffer, size, pos, expected, true);
    dtime_t fast;
    ASSERT_EQ(duckdb::FastTime(buffer, size, fast), valid) << buffer;
    if (valid) {
      ASSERT_EQ(fast, expected) << buffer;
    }
  }
  for (std::string_view text :
       {"24:00:00", "23:60:00", "23:59:60", "23:59:59.1234567", "23:59:59.",
        "23:59", "23-59-59", "2a:59:59", "23:59:59+02", "23:59:59.12a", ""}) {
    dtime_t fast;
    EXPECT_FALSE(duckdb::FastTime(text.data(), text.size(), fast)) << text;
  }
}

}  // namespace
