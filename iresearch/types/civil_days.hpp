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

#include <absl/base/optimization.h>

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>

#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs::civil {

inline constexpr size_t kMaxRows = 256;

template<typename T, size_t kRows = kMaxRows>
struct alignas(kRows == 1 ? alignof(T) : ABSL_CACHELINE_SIZE) Column
  : std::array<T, kRows> {};

using Words = Column<uint32_t>;

inline constexpr int64_t kMicrosPerDay = duckdb::CIVIL_MICROS_PER_DAY;
inline constexpr uint32_t kDaysPer400Years = 146'097;
inline constexpr uint32_t kDaysPer4Years = 1'461;
inline constexpr uint32_t kDaysMarchToDecember = 306;
inline constexpr uint32_t kEpochDay = 719'468;
inline constexpr uint32_t kDaysMarchToDecember = 306;
inline constexpr uint32_t kMonthsPerYear = 12;
inline constexpr uint32_t kMarch = 3;
inline constexpr uint32_t kMonthsOfFourDigitYears = 10'000 * kMonthsPerYear;
inline constexpr int32_t kFirstDay = duckdb::CIVIL_FOUR_DIGIT_MIN_DAYS;
inline constexpr int32_t kLastDay = duckdb::CIVIL_FOUR_DIGIT_MAX_DAYS;
inline constexpr int64_t kFirstMicros = kFirstDay * kMicrosPerDay;
inline constexpr int64_t kLastMicros = (kLastDay + 1) * kMicrosPerDay - 1;

constexpr bool IsWithin(int64_t value, int64_t first, int64_t last) {
  return static_cast<uint64_t>(value) - static_cast<uint64_t>(first) <=
         static_cast<uint64_t>(last) - static_cast<uint64_t>(first);
}

constexpr bool IsFourDigitYear(int64_t micros) {
  return IsWithin(micros, kFirstMicros, kLastMicros);
}

constexpr bool IsDayOfFourDigitYear(int32_t day) {
  return day >= kFirstDay && day <= kLastDay;
}

IRS_FORCE_INLINE inline double PlusHalf(uint64_t whole) {
  return std::bit_cast<double>(whole | std::bit_cast<uint64_t>(0x1p52)) -
         (0x1p52 - 0.5);
}

IRS_FORCE_INLINE inline uint32_t FloorDivide(uint64_t value, double divisor) {
  return static_cast<uint32_t>(
    static_cast<int32_t>(PlusHalf(value) * (1.0 / divisor)));
}

IRS_FORCE_INLINE inline float ToFloat(uint32_t value) {
  return static_cast<float>(static_cast<int32_t>(value));
}

IRS_FORCE_INLINE inline uint32_t Floor(float value) {
  return static_cast<uint32_t>(static_cast<int32_t>(value));
}

IRS_FORCE_INLINE inline uint32_t FloorDivide(uint32_t value, float divisor) {
  return Floor((ToFloat(value) + 0.5F) * (1.0F / divisor));
}

IRS_FORCE_INLINE inline uint32_t Hundreds(uint32_t value) {
  return value * 5'243 >> 19;
}

IRS_FORCE_INLINE inline uint32_t DaysBeforeMonth(uint32_t month) {
  return (979 * month - 2'919) / 32;
}

IRS_FORCE_INLINE inline uint32_t DayOfMicros(uint64_t micros) {
  constexpr uint64_t kUnit = 1 << 13;
  static_assert(kMicrosPerDay % kUnit == 0);
  return FloorDivide(micros / kUnit, double{kMicrosPerDay / kUnit});
}

<<<<<<< HEAD:iresearch/types/civil_days.hpp
inline bool AreFourDigitYears(const int64_t* micros, size_t rows) {
  bool covered = true;
  for (size_t i = 0; i < rows; ++i) {
    covered &= IsFourDigitYear(micros[i]);
  }
  return covered;
}

template<uint32_t kEpoch = kEpochDay>
void SplitDays(const int64_t* IRS_RESTRICT micros, size_t rows,
               uint32_t* IRS_RESTRICT days) {
  for (size_t i = 0; i < rows; ++i) {
    days[i] = DayOfMicros(static_cast<uint64_t>(micros[i]) +
                          uint64_t{kEpoch} * kMicrosPerDay);
  }
}

template<uint32_t kEpoch = kEpochDay>
bool LoadDays(const int64_t* IRS_RESTRICT micros, size_t rows,
              uint32_t* IRS_RESTRICT days) {
  if (!AreFourDigitYears(micros, rows)) {
    return false;
  }
  SplitDays<kEpoch>(micros, rows, days);
  return true;
}

template<uint32_t kEpoch = kEpochDay>
bool LoadDays(const int32_t* IRS_RESTRICT dates, size_t rows,
              uint32_t* IRS_RESTRICT days) {
  bool covered = true;
  for (size_t i = 0; i < rows; ++i) {
    covered &= IsDayOfFourDigitYear(dates[i]);
    days[i] = static_cast<uint32_t>(dates[i]) + kEpoch;
  }
  return covered;
}

=======
>>>>>>> origin/main:server/function/scalar/date/civil_days.hpp
constexpr bool IsLeap(uint32_t century, uint32_t year) {
  return ((year ? year : century) & 3) == 0;
}

struct CivilDay {
  uint32_t century;
  uint32_t year;
  uint32_t day_of_year;
  uint32_t month_and_day;

  uint32_t Month() const { return month_and_day >> 16; }
  uint32_t Day() const { return ((month_and_day & 0xFFFF) * 31'345 >> 26) + 1; }
<<<<<<< HEAD:iresearch/types/civil_days.hpp

  bool IsAfterDecember() const { return day_of_year >= kDaysMarchToDecember; }
  uint32_t CalendarYear() const {
    return century * 100 + year + IsAfterDecember();
  }
  uint32_t CalendarMonth() const {
    return Month() - kMonthsPerYear * IsAfterDecember();
  }
  uint32_t CalendarDayOfYear() const {
    constexpr uint32_t kDaysBeforeMarch = 59;
    return day_of_year + 1 +
           (IsAfterDecember() ? -kDaysMarchToDecember
                              : kDaysBeforeMarch + IsLeap(century, year));
  }
=======
  uint32_t NextYear() const { return day_of_year >= kDaysMarchToDecember; }
>>>>>>> origin/main:server/function/scalar/date/civil_days.hpp
};

IRS_FORCE_INLINE inline CivilDay SplitDay(uint32_t day) {
  static_assert(uint32_t{kLastDay} + kEpochDay < 1 << 22);
  const uint32_t century =
    Floor((ToFloat(day) + 0.75F) * (4.0F / kDaysPer400Years));
  const uint32_t rest = (4 * day + 3 - century * kDaysPer400Years) | 3;
  const uint32_t year = Floor(ToFloat(rest) * (1.0F / kDaysPer4Years));
  const uint32_t day_of_year = (rest - year * kDaysPer4Years) / 4;
  return {.century = century,
          .year = year,
          .day_of_year = day_of_year,
          .month_and_day = 2'141 * day_of_year + 197'913};
}

<<<<<<< HEAD:iresearch/types/civil_days.hpp
IRS_FORCE_INLINE inline uint32_t MonthNumber(uint32_t day) {
  const auto civil = SplitDay(day);
  return (civil.century * 100 + civil.year) * kMonthsPerYear + civil.Month() -
         1;
}

=======
IRS_FORCE_INLINE inline uint32_t IsoWeekday(uint32_t day) {
  return (day + 2) % 7 + 1;
}

struct FourDigitYearDay {
  uint32_t year;
  uint32_t day;
};

struct FourDigitDay {
  uint32_t day;

  IRS_FORCE_INLINE FourDigitYearDay YearDay() const {
    constexpr uint32_t kDaysInJanuaryAndFebruary = 59;
    const auto civil = SplitDay(day);
    const uint32_t next_year = civil.NextYear();
    const uint32_t before_march =
      kDaysInJanuaryAndFebruary + IsLeap(civil.century, civil.year);
    return {.year = 100 * civil.century + civil.year + next_year,
            .day = civil.day_of_year + 1 +
                   (next_year ? -kDaysMarchToDecember : before_march)};
  }
  IRS_FORCE_INLINE uint32_t Month() const {
    const auto civil = SplitDay(day);
    return civil.Month() - 12 * civil.NextYear();
  }
  IRS_FORCE_INLINE uint32_t Day() const { return SplitDay(day).Day(); }
  IRS_FORCE_INLINE uint32_t IsoWeekday() const {
    return civil::IsoWeekday(day);
  }
  IRS_FORCE_INLINE FourDigitDay Thursday() const {
    return {day + 4 - IsoWeekday()};
  }
};

>>>>>>> origin/main:server/function/scalar/date/civil_days.hpp
IRS_FORCE_INLINE inline uint32_t MonthStart(uint32_t century, uint32_t year,
                                            uint32_t month) {
  return kDaysPer4Years * year / 4 - century + century / 4 +
         DaysBeforeMonth(month);
}

IRS_FORCE_INLINE inline uint32_t FirstDayOfMonth(uint32_t month) {
  const uint32_t year = FloorDivide(month, float{kMonthsPerYear});
  return MonthStart(Hundreds(year), year,
                    month - year * kMonthsPerYear + kMarch);
}

struct ShiftedDay {
  uint32_t month;
  uint32_t day;
};

IRS_FORCE_INLINE inline ShiftedDay ShiftMonths(uint32_t day, int32_t months) {
  const uint32_t month =
    MonthNumber(day) + 1 - kMarch + static_cast<uint32_t>(months);
  const uint32_t same_day = FirstDayOfMonth(month) + SplitDay(day).Day() - 1;
  const uint32_t last_day = FirstDayOfMonth(month + 1) - 1;
  return {.month = month, .day = same_day < last_day ? same_day : last_day};
}

}  // namespace irs::civil
