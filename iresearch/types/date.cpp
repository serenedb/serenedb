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

#include "iresearch/types/date.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <cctype>
#include <cstring>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

static_assert(sizeof(date_t) == sizeof(int32_t), "date_t was padded");

const DateSpecial Date::PINF = {"infinity", 3};   // NOLINT
const DateSpecial Date::NINF = {"-infinity", 4};  // NOLINT
const DateSpecial Date::EPOCH = {"epoch", 5};     // NOLINT

const string_t Date::MONTH_NAMES_ABBREVIATED[] = {"Jan", "Feb", "Mar", "Apr",
                                                  "May", "Jun", "Jul", "Aug",
                                                  "Sep", "Oct", "Nov", "Dec"};
const string_t Date::MONTH_NAMES[] = {
  "January", "February", "March",     "April",   "May",      "June",
  "July",    "August",   "September", "October", "November", "December"};
const string_t Date::DAY_NAMES[] = {
  "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"};
const string_t Date::DAY_NAMES_ABBREVIATED[] = {"Sun", "Mon", "Tue", "Wed",
                                                "Thu", "Fri", "Sat"};

void Date::Convert(date_t d, int32_t& year, int32_t& month, int32_t& day) {
  const auto civil = AnyDayToCivil(d.days);
  year = civil.year;
  month = static_cast<int32_t>(civil.month);
  day = static_cast<int32_t>(civil.day);
}

date_t Date::FromDate(int32_t year, int32_t month, int32_t day) {
  date_t result;
  if (!Date::TryFromDate(year, month, day, result)) {
    throw ConversionException("Date out of range: %d-%d-%d", year, month, day);
  }
  return result;
}

bool Date::ParseDoubleDigit(const char* buf, idx_t len, idx_t& pos,
                            int32_t& result) {
  if (pos < len && absl::ascii_isdigit(buf[pos])) {
    result = buf[pos++] - '0';
    if (pos < len && absl::ascii_isdigit(buf[pos])) {
      result = (buf[pos++] - '0') + result * 10;
    }
    return true;
  }
  return false;
}

bool Date::IsSpecialText(const char* buf, idx_t len) {
  idx_t pos = 0;
  while (pos < len && absl::ascii_isspace(buf[pos])) {
    pos++;
  }
  if (pos < len && buf[pos] == '-') {
    pos++;
  }
  return pos < len && absl::ascii_isalpha(buf[pos]);
}

bool Date::TryConvertDateSpecial(const char* buf, idx_t len, idx_t& pos,
                                 const DateSpecial& s) {
  auto p = pos;
  auto special = s.str;
  for (; p < len && *special; ++p) {
    const auto s = *special++;
    if (!s || absl::ascii_tolower(buf[p]) != s) {
      return false;
    }
  }
  if (*special && (p - pos) != s.abbr) {
    return false;
  }
  pos = p;
  return true;
}

bool Date::TryParseEra(const char* buf, idx_t len, bool& bc) {
  if (len < 2 || (len > 2 && absl::ascii_isalpha(buf[2]))) {
    return false;
  }
  const auto first = absl::ascii_tolower(buf[0]);
  const auto second = absl::ascii_tolower(buf[1]);
  bc = first == 'b' && second == 'c';
  return bc || (first == 'a' && second == 'd');
}

bool Date::TryCutEra(const char* buf, idx_t& len, bool& bc) {
  auto end = len;
  while (end > 0 && absl::ascii_isspace(buf[end - 1])) {
    end--;
  }
  if (end < 3 || !absl::ascii_isspace(buf[end - 3]) ||
      !TryParseEra(buf + end - 2, 2, bc)) {
    return false;
  }
  len = end - 3;
  return true;
}

DateCastResult Date::TryConvertDate(const char* buf, idx_t len, idx_t& pos,
                                    date_t& result, bool& special, bool strict,
                                    bool canonical,
                                    optional_ptr<bool> month_range, bool bc) {
  canonical = canonical || strict;
  special = false;
  pos = 0;
  if (len == 0) {
    return DateCastResult::ERROR_INCORRECT_FORMAT;
  }

  int32_t day = 0;
  int32_t month = -1;
  int32_t year = 0;
  bool yearneg = false;
  int sep;

  // skip leading spaces
  while (pos < len && absl::ascii_isspace(buf[pos])) {
    pos++;
  }

  if (pos >= len) {
    return DateCastResult::ERROR_INCORRECT_FORMAT;
  }
  if (buf[pos] == '-') {
    yearneg = true;
    pos++;
    if (pos >= len) {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }
  }
  if (!absl::ascii_isdigit(buf[pos])) {
    // Check for special values
    if (TryConvertDateSpecial(buf, len, pos, PINF)) {
      result = yearneg ? date_t::ninfinity() : date_t::infinity();
    } else if (TryConvertDateSpecial(buf, len, pos, EPOCH)) {
      result = date_t::epoch();
    } else {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }
    // skip trailing spaces - parsing must be strict here
    while (pos < len && absl::ascii_isspace(buf[pos])) {
      pos++;
    }
    special = true;
    return (pos == len) ? DateCastResult::SUCCESS
                        : DateCastResult::ERROR_INCORRECT_FORMAT;
  }
  // first parse the year
  idx_t year_length = 0;
  for (; pos < len && absl::ascii_isdigit(buf[pos]); pos++) {
    if (year >= 100000000) {
      return DateCastResult::ERROR_RANGE;
    }
    year = (buf[pos] - '0') + year * 10;
    year_length++;
  }
  if (year_length < 2 && canonical) {
    return DateCastResult::ERROR_INCORRECT_FORMAT;
  }
  if (yearneg) {
    year = -year;
  }

  if (year_length == 8 && !yearneg && !canonical) {
    day = year % 100;
    month = year / 100 % 100;
    year /= 10000;
  } else {
    if (pos >= len) {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }

    // fetch the separator
    sep = buf[pos++];
    if (sep != ' ' && sep != '-' && sep != '/' && sep != '\\') {
      // invalid separator
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }

    // parse the month
    if (!Date::ParseDoubleDigit(buf, len, pos, month)) {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }

    if (pos >= len) {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }

    if (buf[pos++] != sep) {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }

    if (pos >= len) {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }

    // now parse the day
    if (!Date::ParseDoubleDigit(buf, len, pos, day)) {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }
  }

  // check for an optional trailing " (BC)", or a " BC" or " AD"
  bool era = false;
  bool era_bc = false;
  if (len - pos >= 5 && absl::ascii_isspace(buf[pos]) && buf[pos + 1] == '(' &&
      absl::ascii_tolower(buf[pos + 2]) == 'b' &&
      absl::ascii_tolower(buf[pos + 3]) == 'c' && buf[pos + 4] == ')') {
    era = era_bc = true;
    pos += 5;
  } else if (len - pos >= 3 && absl::ascii_isspace(buf[pos]) &&
             TryParseEra(buf + pos + 1, len - pos - 1, era_bc)) {
    era = true;
    pos += 3;
  }
  if (era && bc) {
    return DateCastResult::ERROR_INCORRECT_FORMAT;
  }
  if (era_bc || bc) {
    if (yearneg || year == 0) {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }
    year = -year + 1;
  }

  // in strict mode, check remaining string for non-space characters
  if (strict) {
    // skip trailing spaces
    while (pos < len && absl::ascii_isspace(buf[pos])) {
      pos++;
    }
    // check position. if end was not reached, non-space chars remaining
    if (pos < len) {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }
  } else {
    // in non-strict mode, check for any direct trailing digits
    if (pos < len && absl::ascii_isdigit(buf[pos])) {
      return DateCastResult::ERROR_INCORRECT_FORMAT;
    }
  }

  if (month_range) {
    *month_range = month < 1 || month > 12;
  }
  return Date::TryFromDate(year, month, day, result)
           ? DateCastResult::SUCCESS
           : DateCastResult::ERROR_RANGE;
}

std::string Date::FormatError(std::string_view str) {
  return absl::StrCat("invalid date field format: \"", str,
                      "\", expected format is (YYYY-MM-DD)");
}

std::string Date::RangeError(std::string_view str) {
  return absl::StrCat("date field value out of range: \"", str, "\"");
}

std::string Date::RangeError(string_t str) { return RangeError(str.AsView()); }

std::string Date::FormatError(string_t str) {
  return FormatError(str.AsView());
}

date_t Date::FromCString(const char* buf, idx_t len, bool strict) {
  date_t result;
  idx_t pos;
  bool special = false;
  switch (TryConvertDate(buf, len, pos, result, special, strict)) {
    case DateCastResult::ERROR_INCORRECT_FORMAT:
      throw ConversionException(FormatError(std::string_view(buf, len)));
    case DateCastResult::ERROR_RANGE:
      throw ConversionException(RangeError(std::string_view(buf, len)));
    case DateCastResult::SUCCESS:
      break;
  }
  return result;
}

date_t Date::FromString(const std::string& str, bool strict) {
  return Date::FromCString(str.c_str(), str.size(), strict);
}

std::string Date::ToString(date_t date) {
  char buffer[DateToStringCast::MAX_LENGTH];
  return std::string(buffer, DateToStringCast::Write(date, buffer));
}

date_t Date::EpochDaysToDate(int32_t epoch) { return (date_t)epoch; }

int32_t Date::EpochDays(date_t date) { return date.days; }

date_t Date::EpochToDate(int64_t epoch) {
  return date_t(UnsafeNumericCast<int32_t>(epoch / Interval::SECS_PER_DAY));
}

int64_t Date::Epoch(date_t date) {
  return ((int64_t)date.days) * Interval::SECS_PER_DAY;
}

int64_t Date::EpochMicroseconds(date_t date) {
  int64_t result;
  if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
        date.days, Interval::MICROS_PER_DAY, result)) {
    throw ConversionException("Could not convert DATE (%s) to microseconds",
                              Date::ToString(date));
  }
  return result;
}

int64_t Date::EpochMilliseconds(date_t date) {
  int64_t result;
  const auto MILLIS_PER_DAY =
    Interval::MICROS_PER_DAY / Interval::MICROS_PER_MSEC;
  if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
        date.days, MILLIS_PER_DAY, result)) {
    throw ConversionException("Could not convert DATE (%s) to milliseconds",
                              Date::ToString(date));
  }
  return result;
}

int32_t Date::ExtractYear(date_t date) { return AnyDayToCivil(date.days).year; }

int32_t Date::ExtractMonth(date_t date) {
  return static_cast<int32_t>(AnyDayToCivil(date.days).month);
}

int32_t Date::ExtractDay(date_t date) {
  return static_cast<int32_t>(AnyDayToCivil(date.days).day);
}

int32_t Date::ExtractDayOfTheYear(date_t date) {
  return static_cast<int32_t>(date.days - AnyCivilToDay(ExtractYear(date), 1) +
                              1);
}

int64_t Date::ExtractJulianDay(date_t date) {
  // Julian Day 0 is (-4713, 11, 24) in the proleptic Gregorian calendar.
  static const int64_t JULIAN_EPOCH = -2440588;
  return date.days - JULIAN_EPOCH;
}

void Date::ExtractISOYearWeek(date_t date, int32_t& year, int32_t& week) {
  const auto thursday = int64_t{date.days} + 4 - ExtractISODayOfTheWeek(date);
  year = AnyDayToCivil(thursday).year;
  week = static_cast<int32_t>((thursday - AnyCivilToDay(year, 1)) / 7 + 1);
}

int32_t Date::ExtractISOWeekNumber(date_t date) {
  int32_t year, week;
  ExtractISOYearWeek(date, year, week);
  return week;
}

int32_t Date::ExtractISOYearNumber(date_t date) {
  int32_t year, week;
  ExtractISOYearWeek(date, year, week);
  return year;
}

int32_t Date::ExtractWeekNumberRegular(date_t date, bool monday_first) {
  const auto weekday = ExtractISODayOfTheWeek(date);
  const auto since_first = monday_first ? weekday - 1 : weekday % 7;
  return (ExtractDayOfTheYear(date) + 6 - since_first) / 7;
}

// Returns the date of the monday of the current week.
date_t Date::GetMondayOfCurrentWeek(date_t date) {
  int32_t dotw = Date::ExtractISODayOfTheWeek(date);
  return date - (dotw - 1);
}

}  // namespace duckdb
