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

#include <cstdint>
#include <iresearch/common/types/cast_helpers.hpp>
#include <iresearch/common/types/civil_date.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/time.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/function/scalar/strftime_format.hpp>
#include <random>
#include <string_view>

#include "tests_shared.hpp"

namespace {

using duckdb::Date;
using duckdb::DateToStringCast;
using duckdb::TimestampToStringCast;

TEST(CivilDateTest, CalendarRoundTripAcrossSupportedRange) {
  constexpr auto kMin = duckdb::CIVIL_MIN_DAYS;
  constexpr auto kMax = duckdb::CIVIL_MAX_DAYS;
  constexpr int32_t kBoundaries[] = {
    kMin,
    kMin + 1,
    -1,
    0,
    1,
    59,
    60,
    365,
    366,
    11016,
    11017,
    duckdb::CIVIL_FOUR_DIGIT_MIN_DAYS,
    duckdb::CIVIL_FOUR_DIGIT_MAX_DAYS,
    kMax - 1,
    kMax,
  };
  const auto check = [](int32_t days) {
    const auto [year, month, day] = duckdb::DaysToCivil(days);
    ASSERT_TRUE(Date::IsValid(year, month, day)) << days;
    EXPECT_EQ(Date::FromDate(year, month, day).days, days);
  };
  for (const auto days : kBoundaries) {
    check(days);
  }
  std::mt19937_64 random{5};
  for (size_t i = 0; i < 200000; ++i) {
    check(kMin + static_cast<int32_t>(random() % (kMax - kMin + 1)));
  }
  for (int32_t days = -800000; days < 800000; ++days) {
    check(days);
  }
}

std::string_view ReferenceDate(char (&text)[32], int32_t days) {
  int32_t year, month, day;
  Date::Convert(duckdb::date_t{days}, year, month, day);
  const auto size =
    absl::SNPrintF(text, sizeof(text), "%04d-%02d-%02d", year, month, day);
  return {text, static_cast<size_t>(size)};
}

void CheckTimestamp(auto timestamp, std::string_view date, uint64_t time,
                    uint64_t per_second, int32_t digits) {
  char text[TimestampToStringCast::MAX_LENGTH];
  const auto size = TimestampToStringCast::Write(timestamp, text);
  const auto seconds = time / per_second;
  char reference[40];
  auto length =
    absl::SNPrintF(reference, sizeof(reference), "%s %02d:%02d:%02d", date,
                   seconds / 3600, seconds / 60 % 60, seconds % 60);
  if (const auto fraction = time % per_second) {
    length += absl::SNPrintF(reference + length, sizeof(reference) - length,
                             ".%0*d", digits, fraction);
    while (reference[length - 1] == '0') {
      --length;
    }
  }
  ASSERT_EQ(std::string_view(text, size), std::string_view(reference, length));
}

TEST(CivilDateTest, FourDigitYearsWithMicrosecondAndNanosecondFractions) {
  constexpr auto kMin = duckdb::CIVIL_FOUR_DIGIT_MIN_DAYS;
  constexpr auto kRange = duckdb::CIVIL_FOUR_DIGIT_MAX_DAYS - kMin + 1;
  std::mt19937_64 random{9};
  for (size_t i = 0; i < 100000; ++i) {
    const auto days = kMin + static_cast<int32_t>(random() % kRange);
    char text[DateToStringCast::MAX_LENGTH];
    const auto size = DateToStringCast::Write(duckdb::date_t{days}, text);
    char reference[32];
    const auto date = ReferenceDate(reference, days);
    ASSERT_EQ(std::string_view(text, size), date);

    auto micros = static_cast<int64_t>(random() % duckdb::CIVIL_MICROS_PER_DAY);
    if (i % 3 == 0) {
      micros -= micros % 1000000;
    } else if (i % 3 == 1) {
      micros -= micros % 1000;
    }
    const duckdb::timestamp_t stamp{days * duckdb::CIVIL_MICROS_PER_DAY +
                                    micros};
    CheckTimestamp(stamp, date, micros, 1000000, 6);

    const auto ns_days = static_cast<int32_t>(random() % 213500) - 106750;
    auto nanos = static_cast<int64_t>(random() % duckdb::CIVIL_NANOS_PER_DAY);
    if (i % 4 == 0) {
      nanos -= nanos % 1000;
    }
    const duckdb::timestamp_ns_t ns_stamp{
      ns_days * duckdb::CIVIL_NANOS_PER_DAY + nanos};
    CheckTimestamp(ns_stamp, ReferenceDate(reference, ns_days), nanos,
                   1000000000, 9);
  }
}

TEST(CivilDateTest, FormatsTimestampFieldsWithoutSeparators) {
  const auto stamp = duckdb::Timestamp::FromDatetime(Date::FromDate(1992, 1, 1),
                                                     duckdb::dtime_t{0});
  EXPECT_EQ(duckdb::StrfTimeFormat::Format(stamp, "%Y%m%d"), "19920101");
}

TEST(CivilDateTest, TimeFormatRequiresSeconds) {
  duckdb::StrpTimeFormat format;
  ASSERT_TRUE(
    duckdb::StrTimeFormat::ParseFormatSpecifier("%H:%M:%S", format).empty());
  // The format API exposes the parsed fields and their time conversion
  // separately.
  duckdb::StrpTimeFormat::ParseResult result;
  ASSERT_TRUE(format.Parse(duckdb::string_t{"12:34:56"}, result));
  EXPECT_EQ(result.ToTime(), duckdb::Time::FromTime(12, 34, 56));
  EXPECT_FALSE(format.Parse(duckdb::string_t{"12:34"}, result));
  EXPECT_FALSE(result.error_message.empty());
}

}  // namespace
