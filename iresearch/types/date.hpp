////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <compare>
#include <functional>
#include <limits>

#include "iresearch/types/civil.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"

namespace duckdb {

//! Type used to represent dates (days since 1970-01-01)
struct date_t {  // NOLINT
  int32_t days;

  date_t() = default;
  explicit inline date_t(int32_t days_p) : days(days_p) {}

  // explicit conversion
  explicit inline operator int32_t() const { return days; }

  // comparison operators
  auto operator<=>(const date_t& rhs) const = default;

  // arithmetic operators
  inline date_t operator+(const int32_t& days) const {
    return date_t(this->days + days);
  }
  inline date_t operator-(const int32_t& days) const {
    return date_t(this->days - days);
  }

  // in-place operators
  inline date_t& operator+=(const int32_t& days) {
    this->days += days;
    return *this;
  }
  inline date_t& operator-=(const int32_t& days) {
    this->days -= days;
    return *this;
  }

  // special values
  static inline date_t infinity() {  // NOLINT
    return date_t(std::numeric_limits<int32_t>::max());
  }  // NOLINT
  static inline date_t ninfinity() {  // NOLINT
    return date_t(-std::numeric_limits<int32_t>::max());
  }  // NOLINT
  static inline date_t epoch() {  // NOLINT
    return date_t(0);
  }  // NOLINT

  inline bool IsFinite() const {
    return *this > ninfinity() && *this < infinity();
  }
};

enum class DateCastResult : uint8_t {
  SUCCESS,
  ERROR_INCORRECT_FORMAT,
  ERROR_RANGE,
};

struct DateSpecial {
  const char* str;   // The full string
  const idx_t abbr;  // The abbreviation length
};

//! The Date class is a static class that holds helper functions for the Date
//! type.
class Date {
 public:
  static const DateSpecial PINF;   // NOLINT
  static const DateSpecial NINF;   // NOLINT
  static const DateSpecial EPOCH;  // NOLINT

  static const string_t MONTH_NAMES[12];
  static const string_t MONTH_NAMES_ABBREVIATED[12];
  static const string_t DAY_NAMES[7];
  static const string_t DAY_NAMES_ABBREVIATED[7];

  // min date is 5877642-06-25 (BC) (-2^31+2)
  constexpr static const int32_t DATE_MIN_YEAR = -5877641;
  constexpr static const int32_t DATE_MIN_MONTH = 6;
  constexpr static const int32_t DATE_MIN_DAY = 25;
  // max date is 5881580-07-10 (2^31-2)
  constexpr static const int32_t DATE_MAX_YEAR = 5881580;
  constexpr static const int32_t DATE_MAX_MONTH = 7;
  constexpr static const int32_t DATE_MAX_DAY = 10;
  constexpr static const int32_t EPOCH_YEAR = 1970;

 public:
  //! Convert an infinite temporal object to a string
  template<typename T>
  static inline std::string ToInfinity(const T& t) {
    D_ASSERT(!t.IsFinite());
    return t == T::infinity() ? PINF.str : NINF.str;
  }
  //! Convert a date object to a string in the format "YYYY-MM-DD"
  static std::string ToString(date_t date);
  //! Try to convert the string as a give "special" date (e.g, PINF, ...)
  //! Returns true if it was successful and updates the scan pos.
  static bool IsSpecialText(const char* buf, idx_t len);
  static bool TryConvertDateSpecial(const char* buf, idx_t len, idx_t& pos,
                                    const DateSpecial& special);
  static bool TryParseEra(const char* buf, idx_t len, bool& bc);
  static bool TryCutEra(const char* buf, idx_t& len, bool& bc);
  //! Try to convert text in a buffer to a date; returns true if parsing was
  //! successful If the date was a "special" value, the special flag will be
  //! set.
  static DateCastResult TryConvertDate(const char* buf, idx_t len, idx_t& pos,
                                       date_t& result, bool& special,
                                       bool strict = false,
                                       bool canonical = false,
                                       optional_ptr<bool> month_range = nullptr,
                                       bool bc = false);

  //! Extract the year, month and day from a given date object
  static void Convert(date_t date, int32_t& out_year, int32_t& out_month,
                      int32_t& out_day);
  //! Create a Date object from a specified (year, month, day) combination
  static date_t FromDate(int32_t year, int32_t month, int32_t day);
  static bool TryFromDate(int32_t year, int32_t month, int32_t day,
                          date_t& result) {
    if (month < 1 || month > 12 ||
        (static_cast<uint32_t>(day) - 1 >= 28 &&
         (day < 1 || day > MonthDays(year, month)))) {
      return false;
    }
    if (year < CIVIL_MIN_YEAR || year > CIVIL_MAX_YEAR) [[unlikely]] {
      const auto days = AnyCivilToDay(year, month, day);
      if (days <= date_t::ninfinity().days || days >= date_t::infinity().days) {
        return false;
      }
      result = date_t(static_cast<int32_t>(days));
      return true;
    }
    result = date_t(CivilToDays(year, month, day));
    return true;
  }

  //! Returns true if (year) is a leap year, and false otherwise
  static constexpr bool IsLeapYear(int32_t year) {
    return (year & (year % 25 == 0 ? 15 : 3)) == 0;
  }

  //! Returns true if the specified (year, month, day) combination is a valid
  //! date
  static bool IsValid(int32_t year, int32_t month, int32_t day) {
    date_t date;
    return TryFromDate(year, month, day, date);
  }

  //! The max number of days in a month of a given year
  static constexpr int32_t MonthDays(int32_t year, int32_t month) {
    return month == 2 ? 28 + IsLeapYear(year)
                      : 30 + ((month + (month >> 3)) & 1);
  }

  //! Extract the epoch from the date (seconds since 1970-01-01)
  static int64_t Epoch(date_t date);
  //! Extract the epoch from the date (microseconds since 1970-01-01)
  static int64_t EpochMicroseconds(date_t date);
  //! Extract the epoch from the date (milliseconds since 1970-01-01)
  static int64_t EpochMilliseconds(date_t date);
  //! Convert the epoch (seconds since 1970-01-01) to a date_t
  static date_t EpochToDate(int64_t epoch);

  //! Extract the number of days since epoch (days since 1970-01-01)
  static int32_t EpochDays(date_t date);

  static constexpr int32_t ToAstronomicalYear(int32_t year) {
    return year + (year < 0);
  }
  static constexpr int32_t FromAstronomicalYear(int32_t year) {
    return year > 0 ? year : year - 1;
  }

  //! Extract year of a date entry
  static constexpr int32_t ExtractYear(date_t date) {
    return AnyDayToYearDay(date.days).year;
  }
  //! Extract month of a date entry
  static constexpr int32_t ExtractMonth(date_t date) {
    return static_cast<int32_t>(AnyDayToCivil(date.days).month);
  }
  //! Extract day of a date entry
  static constexpr int32_t ExtractDay(date_t date) {
    return static_cast<int32_t>(AnyDayToCivil(date.days).day);
  }
  //! Extract the day of the week (1-7)
  static constexpr int32_t ExtractISODayOfTheWeek(date_t date) {
    constexpr uint32_t EPOCH_THURSDAY = (uint32_t{1} << 31) + 1;
    return static_cast<int32_t>(
      (static_cast<uint32_t>(date.days) + EPOCH_THURSDAY) % 7 + 1);
  }
  //! Extract the day of the year
  static constexpr int32_t ExtractDayOfTheYear(date_t date) {
    return static_cast<int32_t>(AnyDayToYearDay(date.days).day);
  }
  //! Extract the day of the year
  static int64_t ExtractJulianDay(date_t date);
  //! Extract the ISO week number
  //! ISO weeks start on Monday and the first week of a year
  //! contains January 4 of that year.
  //! In the ISO week-numbering system, it is possible for early-January dates
  //! to be part of the 52nd or 53rd week of the previous year.
  static constexpr void ExtractISOYearWeek(date_t date, int32_t& year,
                                           int32_t& week) {
    const auto thursday =
      AnyDayToYearDay(int64_t{date.days} + 4 - ExtractISODayOfTheWeek(date));
    year = thursday.year;
    week = static_cast<int32_t>((thursday.day + 6) / 7);
  }
  static constexpr int32_t ExtractISOWeekNumber(date_t date) {
    int32_t year;
    int32_t week;
    ExtractISOYearWeek(date, year, week);
    return week;
  }
  static constexpr int32_t ExtractISOYearNumber(date_t date) {
    int32_t year;
    int32_t week;
    ExtractISOYearWeek(date, year, week);
    return year;
  }
  //! Extract the week number as Python handles it.
  //! Either Monday or Sunday is the first day of the week,
  //! and any date before the first Monday/Sunday returns week 0
  //! This is a bit more consistent because week numbers in a year are always
  //! incrementing
  static constexpr int32_t ExtractWeekNumberRegular(date_t date,
                                                    bool monday_first = true) {
    const auto weekday = ExtractISODayOfTheWeek(date);
    const auto since_first = monday_first ? weekday - 1 : weekday % 7;
    return (ExtractDayOfTheYear(date) + 6 - since_first) / 7;
  }
  //! Returns the date of the monday of the current week.
  static date_t GetMondayOfCurrentWeek(date_t date);

  //! Helper function to parse two digits from a string (e.g. "30" -> 30, "03"
  //! -> 3, "3" -> 3)
  static bool ParseDoubleDigit(const char* buf, idx_t len, idx_t& pos,
                               int32_t& result);

  static std::string FormatError(std::string_view str);
  static std::string RangeError(std::string_view str);
};

}  // namespace duckdb
namespace std {

//! Date
template<>
struct hash<duckdb::date_t> {
  std::size_t operator()(const duckdb::date_t& k) const {
    using std::hash;
    return hash<int32_t>()((int32_t)k);
  }
};

}  // namespace std
