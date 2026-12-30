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

#include <cstdint>

namespace duckdb {

struct CivilDate {
  int32_t year;
  uint32_t month;
  uint32_t day;
};

struct CivilYearDay {
  int32_t year;
  uint32_t day;
};

static constexpr int32_t CIVIL_CYCLE_DAYS = 146097;
static constexpr int32_t CIVIL_CYCLE_YEARS = 400;
static constexpr int32_t CIVIL_MIN_DAYS = -12699116;
static constexpr int32_t CIVIL_MAX_DAYS = 1061042400;
static constexpr int32_t CIVIL_MIN_YEAR = -32799;
static constexpr int32_t CIVIL_MAX_YEAR = 2906943;
static constexpr int32_t CIVIL_FOUR_DIGIT_MIN_DAYS = -719162;
static constexpr int32_t CIVIL_FOUR_DIGIT_MAX_DAYS = 2932896;
static constexpr int64_t CIVIL_MICROS_PER_DAY = 86400000000;
static constexpr int64_t CIVIL_NANOS_PER_DAY = CIVIL_MICROS_PER_DAY * 1000;

constexpr CivilYearDay SplitCivilYears(uint32_t days) noexcept {
  const uint32_t n1 = 4 * days + 3;
  const uint32_t century = n1 / 146097;
  const uint32_t n2 = 4 * (n1 % 146097 / 4) + 3;
  const uint64_t p2 = uint64_t{2939745} * n2;
  return {static_cast<int32_t>(100 * century + static_cast<uint32_t>(p2 >> 32)),
          static_cast<uint32_t>(p2) / 2939745 / 4};
}

constexpr CivilDate DaysToCivil(int32_t days) noexcept {
  constexpr uint32_t ERAS = 82;
  constexpr uint32_t SHIFT = 719468 + 146097 * ERAS;
  const auto [year, day_of_year] =
    SplitCivilYears(static_cast<uint32_t>(days) + SHIFT);
  const uint32_t n3 = 2141 * day_of_year + 197913;
  const uint32_t month = n3 >> 16;
  const uint32_t day = (n3 & 0xFFFF) / 2141;
  const uint32_t jan_feb = day_of_year >= 306;
  return {static_cast<int32_t>(year - 400 * ERAS + jan_feb),
          jan_feb ? month - 12 : month, day + 1};
}

constexpr CivilYearDay DaysToYearDay(int32_t days) noexcept {
  const auto [year, day] =
    SplitCivilYears(static_cast<uint32_t>(days - CIVIL_MIN_DAYS));
  return {CIVIL_MIN_YEAR + year, day + 1};
}

template<auto CONVERT>
constexpr auto ConvertAnyDay(int64_t day) noexcept {
  int64_t cycles = 0;
  if (day < CIVIL_MIN_DAYS || day > CIVIL_MAX_DAYS) [[unlikely]] {
    cycles = day / CIVIL_CYCLE_DAYS;
    day %= CIVIL_CYCLE_DAYS;
  }
  auto date = CONVERT(static_cast<int32_t>(day));
  date.year += static_cast<int32_t>(cycles * CIVIL_CYCLE_YEARS);
  return date;
}

constexpr CivilDate AnyDayToCivil(int64_t day) noexcept {
  return ConvertAnyDay<DaysToCivil>(day);
}

constexpr CivilYearDay AnyDayToYearDay(int64_t day) noexcept {
  return ConvertAnyDay<DaysToYearDay>(day);
}

constexpr int32_t CivilToDays(int32_t year, int32_t month,
                              int32_t day = 1) noexcept {
  constexpr uint32_t ERAS = 82;
  constexpr uint32_t SHIFT = 719469 + 146097 * ERAS;
  const uint32_t jan_feb = month <= 2;
  const uint32_t shifted_year =
    static_cast<uint32_t>(year) + 400 * ERAS - jan_feb;
  const uint32_t shifted_month = static_cast<uint32_t>(month) + 12 * jan_feb;
  const uint32_t century = shifted_year / 100;
  return static_cast<int32_t>(1461 * shifted_year / 4 - century + century / 4 +
                              (979 * shifted_month - 2919) / 32 +
                              static_cast<uint32_t>(day) - SHIFT);
}

constexpr int64_t AnyCivilToDay(int64_t year, int32_t month,
                                int32_t day = 1) noexcept {
  int64_t cycles = 0;
  if (year < CIVIL_MIN_YEAR || year > CIVIL_MAX_YEAR) [[unlikely]] {
    cycles = year / CIVIL_CYCLE_YEARS;
    year %= CIVIL_CYCLE_YEARS;
  }
  return cycles * CIVIL_CYCLE_DAYS +
         CivilToDays(static_cast<int32_t>(year), month, day);
}

static_assert(CivilToDays(CIVIL_MIN_YEAR, 1) == CIVIL_MIN_DAYS);

}  // namespace duckdb
