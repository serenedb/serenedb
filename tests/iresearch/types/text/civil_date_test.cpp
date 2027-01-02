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
#include <limits>
#include <random>
#include <string_view>
#include <vector>

#include "iresearch/types/civil.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/icu/datetime/grego.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::Date;
using duckdb::DateToStringCast;
using duckdb::TimestampToStringCast;
using duckdb::TimeToStringCast;
using duckdb::TimeTzToStringCast;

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

struct CountedDay {
  int32_t year = 1970;
  int32_t month = 1;
  int32_t day = 1;
  int32_t day_of_year = 1;
  int32_t weekday = 4;
  int32_t mondays = 0;
  int32_t sundays = 0;

  bool IsLeapYear() const {
    return year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
  }

  int32_t MonthDays() const {
    constexpr int32_t kDays[] = {31, 28, 31, 30, 31, 30,
                                 31, 31, 30, 31, 30, 31};
    return kDays[month - 1] + (month == 2 && IsLeapYear());
  }

  void Advance() {
    ++day;
    ++day_of_year;
    weekday = weekday % 7 + 1;
    if (day > MonthDays()) {
      day = 1;
      ++month;
    }
    if (month > 12) {
      month = 1;
      ++year;
      day_of_year = 1;
      mondays = 0;
      sundays = 0;
    }
    mondays += weekday == 1;
    sundays += weekday == 7;
  }
};

TEST(CivilDateTest, EveryDayOfACycleIsCounted) {
  std::vector<CountedDay> days(duckdb::CIVIL_CYCLE_DAYS + 7);
  for (size_t i = 1; i < days.size(); ++i) {
    days[i] = days[i - 1];
    days[i].Advance();
  }
  ASSERT_EQ(days[duckdb::CIVIL_CYCLE_DAYS].year, 2370);
  ASSERT_EQ(days[duckdb::CIVIL_CYCLE_DAYS].day_of_year, 1);
  ASSERT_EQ(days[duckdb::CIVIL_CYCLE_DAYS].weekday, days[0].weekday);
  for (const int32_t cycle : {-14697, -86, -1, 0, 1, 7262, 14697}) {
    for (int32_t i = 0; i < duckdb::CIVIL_CYCLE_DAYS; ++i) {
      const auto& expected = days[i];
      const duckdb::date_t date{cycle * duckdb::CIVIL_CYCLE_DAYS + i};
      const auto year = expected.year + cycle * duckdb::CIVIL_CYCLE_YEARS;
      const auto civil = duckdb::AnyDayToCivil(date.days);
      ASSERT_EQ(civil.year, year) << date.days;
      ASSERT_EQ(civil.month, expected.month) << date.days;
      ASSERT_EQ(civil.day, expected.day) << date.days;
      ASSERT_EQ(duckdb::AnyCivilToDay(year, expected.month, expected.day),
                date.days);
      if (year >= duckdb::CIVIL_MIN_YEAR && year <= duckdb::CIVIL_MAX_YEAR) {
        ASSERT_EQ(duckdb::CivilToDays(year, expected.month, expected.day),
                  date.days);
      }
      ASSERT_EQ(Date::MonthDays(year, expected.month), expected.MonthDays());
      ASSERT_EQ(Date::ExtractDayOfTheYear(date), expected.day_of_year);
      ASSERT_EQ(Date::ExtractISODayOfTheWeek(date), expected.weekday);
      ASSERT_EQ(
        Date::WeekNumberRegular(Date::ExtractDayOfTheYear(date),
                                Date::ExtractISODayOfTheWeek(date), true),
        expected.mondays);
      ASSERT_EQ(
        Date::WeekNumberRegular(Date::ExtractDayOfTheYear(date),
                                Date::ExtractISODayOfTheWeek(date), false),
        expected.sundays);
      if (i >= 7) {
        const auto& thursday = days[i + 4 - expected.weekday];
        int32_t iso_year;
        int32_t week;
        Date::ExtractISOYearWeek(date, iso_year, week);
        ASSERT_EQ(iso_year, thursday.year + cycle * duckdb::CIVIL_CYCLE_YEARS);
        ASSERT_EQ(week, (thursday.day_of_year + 6) / 7);
      }
      int32_t field_year;
      int8_t month;
      int8_t day;
      int8_t weekday;
      int16_t day_of_year;
      duckdb::datetime::Grego::DayToFields(date.days, field_year, month, day,
                                           weekday, day_of_year);
      ASSERT_EQ(field_year, year);
      ASSERT_EQ(month, expected.month - 1);
      ASSERT_EQ(day, expected.day);
      ASSERT_EQ(weekday, expected.weekday % 7 + 1);
      ASSERT_EQ(day_of_year, expected.day_of_year);
    }
  }
}

TEST(CivilDateTest, OnlyRealDaysInRangeAreDates) {
  constexpr int32_t kValid[][3] = {{-5877641, 6, 25}, {5881580, 7, 10},
                                   {0, 2, 29},        {2000, 2, 29},
                                   {2024, 2, 29},     {1, 1, 1}};
  constexpr int32_t kInvalid[][3] = {
    {-5877641, 6, 24},
    {5881580, 7, 11},
    {1900, 2, 29},
    {2023, 2, 29},
    {2024, 2, 30},
    {2024, 4, 31},
    {2024, 0, 1},
    {2024, 13, 1},
    {2024, 1, 0},
    {2024, 12, 32},
    {2024, 1, -1},
    {std::numeric_limits<int32_t>::max(), 1, 1},
    {std::numeric_limits<int32_t>::min(), 12, 31},
  };
  duckdb::date_t date;
  for (const auto& [year, month, day] : kValid) {
    ASSERT_TRUE(Date::TryFromDate(year, month, day, date));
    const auto civil = duckdb::AnyDayToCivil(date.days);
    EXPECT_EQ(civil.year, year);
    EXPECT_EQ(civil.month, month);
    EXPECT_EQ(civil.day, day);
  }
  for (const auto& [year, month, day] : kInvalid) {
    EXPECT_FALSE(Date::IsValid(year, month, day))
      << year << "-" << month << "-" << day;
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

std::string ReferenceTime(uint64_t time, uint64_t per_second, int32_t digits) {
  const auto seconds = time / per_second;
  auto text = absl::StrFormat("%02d:%02d:%02d", seconds / 3600,
                              seconds / 60 % 60, seconds % 60);
  if (const auto fraction = time % per_second) {
    absl::StrAppendFormat(&text, ".%0*d", digits, fraction);
    text.erase(text.find_last_not_of('0') + 1);
  }
  return text;
}

TEST(CivilDateTest, TimesOfDay) {
  std::mt19937_64 random{11};
  char text[TimeTzToStringCast::MAX_LENGTH];
  for (size_t i = 0; i < 100000; ++i) {
    auto nanos =
      static_cast<int64_t>(random() % (duckdb::CIVIL_NANOS_PER_DAY + 1));
    nanos -= nanos % (i % 4 == 0 ? 1000000000 : i % 4 == 1 ? 1000000 : 1);
    ASSERT_EQ(std::string_view(
                text, TimeToStringCast::Write(duckdb::dtime_ns_t{nanos}, text)),
              ReferenceTime(nanos, 1000000000, 9));
    const auto micros = nanos / 1000;
    ASSERT_EQ(std::string_view(
                text, TimeToStringCast::Write(duckdb::dtime_t{micros}, text)),
              ReferenceTime(micros, 1000000, 6));
  }
  EXPECT_THROW(TimeToStringCast::Write(duckdb::dtime_t{-1}, text),
               irs::DatetimeFieldOverflow);
}

TEST(CivilDateTest, OffsetsFromUtc) {
  char text[16];
  const auto check = [&](int32_t seconds, std::string_view expected) {
    EXPECT_EQ(
      std::string_view(text, duckdb::Time::WriteUTCOffset(seconds, text)),
      expected);
  };
  check(0, "+00");
  check(3600, "+01");
  check(-12600, "-03:30");
  check(-7, "-00:00:07");
  check(57599, "+15:59:59");
}

TEST(CivilDateTest, IntervalsShowHoursInFull) {
  using duckdb::interval_t;
  char text[duckdb::IntervalToStringCast::MAX_LENGTH];
  const auto check = [&](interval_t interval, std::string_view expected) {
    EXPECT_EQ(std::string_view(
                text, duckdb::IntervalToStringCast::Format(interval, text)),
              expected);
  };
  constexpr int64_t kHour = 3600000000;
  check({0, 0, 0}, "00:00:00");
  check({0, 0, 1}, "00:00:00.000001");
  check({0, 0, -kHour * 9 - 1500000}, "-09:00:01.5");
  check({0, 0, kHour * 99 + 1}, "99:00:00.000001");
  check({0, 0, kHour * 100}, "100:00:00");
  check({14, -3, kHour * 5}, "1 year 2 mons -3 days +05:00:00");
  check({0, 0, std::numeric_limits<int64_t>::min()},
        "-2562047788:00:54.775808");
  check({0, 0, std::numeric_limits<int64_t>::max()}, "2562047788:00:54.775807");
}

}  // namespace
