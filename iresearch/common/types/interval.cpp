////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/types/interval.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <limits>

#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/operator/numeric_cast.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr idx_t MAX_EXACT_FRACTION_DIGITS = 15;
constexpr idx_t MICROSECOND_DIGITS = 6;

void AssignFieldOverflowErrorOrThrow(std::string_view input,
                                     std::string* error_message) {
  HandleCastError::AssignError(
    absl::StrCat("interval field value out of range: \"", input, "\""),
    error_message, nullptr, QueryLocation(), "INTERVAL_FIELD_OVERFLOW");
}

}  // namespace

bool Interval::FromString(const std::string& str, interval_t& result) {
  std::string error_message;
  return Interval::FromCString(str.c_str(), str.size(), result, &error_message,
                               false);
}

template<typename T>
bool IntervalTryAddition(std::string_view input, T& target, int64_t value,
                         int64_t multiplier, std::string* error_message,
                         double fraction = 0) {
  int64_t addition;
  T addition_base;
  if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
        value, multiplier, addition) ||
      !NumericTryCast::Operation<int64_t, T>(addition, addition_base) ||
      !TryAddOperator::Operation<T, T, T>(target, addition_base, target)) {
    AssignFieldOverflowErrorOrThrow(input, error_message);
    return false;
  }
  if (std::fabs(fraction) > 1e-10) {
    const double scaled = fraction * static_cast<double>(multiplier);
    if constexpr (std::is_same_v<T, int64_t>) {
      addition = static_cast<int64_t>(scaled);
      const double rest = scaled - static_cast<double>(addition);
      addition += (rest > 0.5) - (rest < -0.5);
    } else {
      addition = std::llrint(scaled);
    }
    if (!TryAddOperator::Operation<T, T, T>(
          target, UnsafeNumericCast<T>(addition), target)) {
      AssignFieldOverflowErrorOrThrow(input, error_message);
      return false;
    }
  }
  return true;
}

static bool AddIntervalPart(std::string_view input, interval_t& result,
                            DatePartSpecifier specifier,
                            std::string_view specifier_str, int64_t number,
                            double fraction, std::string* error_message) {
  switch (specifier) {
    case DatePartSpecifier::MILLENNIUM:
      if (!IntervalTryAddition<int32_t>(input, result.months, number,
                                        Interval::MONTHS_PER_MILLENIUM,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::CENTURY:
      if (!IntervalTryAddition<int32_t>(input, result.months, number,
                                        Interval::MONTHS_PER_CENTURY,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::DECADE:
      if (!IntervalTryAddition<int32_t>(input, result.months, number,
                                        Interval::MONTHS_PER_DECADE,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::YEAR:
      if (!IntervalTryAddition<int32_t>(input, result.months, number,
                                        Interval::MONTHS_PER_YEAR,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::QUARTER: {
      if (!IntervalTryAddition<int32_t>(input, result.months, number,
                                        Interval::MONTHS_PER_QUARTER,
                                        error_message)) {
        return false;
      }
      // Reduce to fraction of a month
      int32_t month =
        static_cast<int32_t>(fraction * Interval::MONTHS_PER_QUARTER);
      if (!IntervalTryAddition<int32_t>(input, result.months, month, 1,
                                        error_message)) {
        return false;
      }
      fraction = fraction * Interval::MONTHS_PER_QUARTER - month;
      if (!IntervalTryAddition<int32_t>(input, result.days, 0,
                                        Interval::DAYS_PER_MONTH, error_message,
                                        fraction)) {
        return false;
      }
      break;
    }
    case DatePartSpecifier::MONTH: {
      if (!IntervalTryAddition<int32_t>(input, result.months, number, 1,
                                        error_message)) {
        return false;
      }
      int32_t day = static_cast<int32_t>(fraction * Interval::DAYS_PER_MONTH);
      if (!IntervalTryAddition<int32_t>(input, result.days, day, 1,
                                        error_message)) {
        return false;
      }
      fraction = fraction * Interval::DAYS_PER_MONTH - day;
      if (!IntervalTryAddition<int64_t>(input, result.micros, 0,
                                        Interval::MICROS_PER_DAY, error_message,
                                        fraction)) {
        return false;
      }
      break;
    }
    case DatePartSpecifier::DAY:
      if (!IntervalTryAddition<int32_t>(input, result.days, number, 1,
                                        error_message) ||
          !IntervalTryAddition<int64_t>(input, result.micros, 0,
                                        Interval::MICROS_PER_DAY, error_message,
                                        fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::WEEK: {
      if (!IntervalTryAddition<int32_t>(input, result.days, number,
                                        Interval::DAYS_PER_WEEK,
                                        error_message)) {
        return false;
      }
      // Reduce to fraction of a day
      int32_t day = static_cast<int32_t>(fraction * Interval::DAYS_PER_WEEK);
      if (!IntervalTryAddition<int32_t>(input, result.days, day, 1,
                                        error_message)) {
        return false;
      }
      fraction = fraction * Interval::DAYS_PER_WEEK - day;
      if (!IntervalTryAddition<int64_t>(input, result.micros, 0,
                                        Interval::MICROS_PER_DAY, error_message,
                                        fraction)) {
        return false;
      }
      break;
    }
    case DatePartSpecifier::MICROSECONDS:
      if (!IntervalTryAddition<int64_t>(input, result.micros, number, 1,
                                        error_message)) {
        return false;
      }
      break;
    case DatePartSpecifier::MILLISECONDS:
      if (!IntervalTryAddition<int64_t>(input, result.micros, number,
                                        Interval::MICROS_PER_MSEC,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::SECOND:
      if (!IntervalTryAddition<int64_t>(input, result.micros, number,
                                        Interval::MICROS_PER_SEC, error_message,
                                        fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::MINUTE:
      if (!IntervalTryAddition<int64_t>(input, result.micros, number,
                                        Interval::MICROS_PER_MINUTE,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::HOUR:
      if (!IntervalTryAddition<int64_t>(input, result.micros, number,
                                        Interval::MICROS_PER_HOUR,
                                        error_message, fraction)) {
        return false;
      }
      break;
    default:
      HandleCastError::AssignError(
        absl::StrCat("extract specifier \"", specifier_str,
                     "\" not supported for interval"),
        error_message);
      return false;
  }
  return true;
}

bool Interval::FromCString(const char* str, idx_t len, interval_t& result,
                           std::string* error_message, bool strict) {
  const std::string_view input(str, len);
  idx_t pos = 0;
  idx_t start_pos;
  bool negative;
  bool found_any = false;
  int64_t number;
  double fraction;
  DatePartSpecifier specifier;
  std::string_view specifier_str;

  result.days = 0;
  result.micros = 0;
  result.months = 0;

  if (len == 0) {
    return false;
  }

  switch (str[pos]) {
    case '@':
      pos++;
      goto standard_interval;
    case 'P':
    case 'p':
      pos++;
      goto posix_interval;
    default:
      goto standard_interval;
  }
standard_interval:
  // start parsing a standard interval (e.g. 2 years 3 months...)
  for (; pos < len; pos++) {
    char c = str[pos];
    if (c == ' ' || c == '\t' || c == '\n') {
      // skip spaces
      continue;
    } else if (c >= '0' && c <= '9') {
      // start parsing a positive number
      negative = false;
      goto interval_parse_number;
    } else if (c == '-' || c == '+') {
      negative = c == '-';
      pos++;
      goto interval_parse_number;
    } else if (c == 'a' || c == 'A') {
      // parse the word "ago" as the final specifier
      goto interval_parse_ago;
    } else {
      // unrecognized character, expected a number or end of string
      return false;
    }
  }
  goto end_of_string;
interval_parse_number:
  start_pos = pos;
  for (; pos < len; pos++) {
    char c = str[pos];
    if (c >= '0' && c <= '9') {
      // the number continues
      continue;
    } else if (c == ':') {
      // colon: we are parsing a time
      goto interval_parse_time;
    } else {
      break;
    }
  }
  {
    if (pos == start_pos) {
      return false;
    }
    string_t nr_string(str + start_pos,
                       UnsafeNumericCast<uint32_t>(pos - start_pos));
    if (!TryCast::Operation<string_t, int64_t>(nr_string, number)) {
      AssignFieldOverflowErrorOrThrow(input, error_message);
      return false;
    }
    fraction = 0;
    if (pos < len && str[pos] == '.') {
      idx_t frac_start = 0;
      for (++pos; pos < len && absl::ascii_isdigit(str[pos]); ++pos) {
        if (frac_start == 0) {
          frac_start = pos;
        }
      }
      if (frac_start != 0) {
        string_t frac_string(str + frac_start - 1,
                             UnsafeNumericCast<uint32_t>(pos - frac_start + 1));
        fraction = Cast::Operation<string_t, double>(frac_string);
      }
    }
    if (negative) {
      number = -number;
      fraction = -fraction;
    }
    goto interval_parse_identifier;
  }
interval_parse_time:
  {
    // parse the remainder of the time as a Time type
    dtime_t time;
    idx_t pos;
    if (!Time::TryConvertInterval(str + start_pos, len - start_pos, pos,
                                  time)) {
      return false;
    }
    if (!IntervalTryAddition<int64_t>(input, result.micros,
                                      negative ? -time.value : time.value, 1,
                                      error_message)) {
      return false;
    }
    found_any = true;
    goto end_of_string;
  }
interval_parse_identifier:
  for (; pos < len; pos++) {
    char c = str[pos];
    if (c == ' ' || c == '\t' || c == '\n') {
      // skip spaces at the start
      continue;
    } else {
      break;
    }
  }
  // now parse the identifier
  start_pos = pos;
  for (; pos < len; pos++) {
    char c = str[pos];
    if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
      // keep parsing the string
      continue;
    } else {
      break;
    }
  }
  specifier_str = std::string_view(str + start_pos, pos - start_pos);

  // Special case SS[.FFFFFF] - implied SECONDS/MICROSECONDS
  if (specifier_str.empty() && !found_any) {
    if (!IntervalTryAddition<int64_t>(input, result.micros, number,
                                      MICROS_PER_SEC, error_message) ||
        !IntervalTryAddition<int64_t>(input, result.micros, 0, MICROS_PER_SEC,
                                      error_message, fraction)) {
      return false;
    }
    found_any = true;
    // parse any trailing whitespace
    for (; pos < len; pos++) {
      char c = str[pos];
      if (c == ' ' || c == '\t' || c == '\n') {
        continue;
      } else {
        return false;
      }
    }
    goto end_of_string;
  }

  if (!TryGetDatePartSpecifier(specifier_str, specifier)) {
    HandleCastError::AssignError(
      absl::StrCat("extract specifier \"", specifier_str, "\" not recognized"),
      error_message);
    return false;
  }
  if (!AddIntervalPart(input, result, specifier, specifier_str, number,
                       fraction, error_message)) {
    return false;
  }
  found_any = true;
  goto standard_interval;
interval_parse_ago:
  D_ASSERT(str[pos] == 'a' || str[pos] == 'A');
  // parse the "ago" string at the end of the interval
  if (len - pos < 3) {
    return false;
  }
  pos++;
  if (!(str[pos] == 'g' || str[pos] == 'G')) {
    return false;
  }
  pos++;
  if (!(str[pos] == 'o' || str[pos] == 'O')) {
    return false;
  }
  pos++;
  // parse any trailing whitespace
  for (; pos < len; pos++) {
    char c = str[pos];
    if (c == ' ' || c == '\t' || c == '\n') {
      continue;
    } else {
      return false;
    }
  }
  // invert all the values
  if (result.months == std::numeric_limits<int32_t>::min() ||
      result.days == std::numeric_limits<int32_t>::min() ||
      result.micros == std::numeric_limits<int64_t>::min()) {
    AssignFieldOverflowErrorOrThrow(input, error_message);
    return false;
  }

  result.months = -result.months;
  result.days = -result.days;
  result.micros = -result.micros;
  goto end_of_string;
end_of_string:
  if (!found_any) {
    // end of string and no identifiers were found: cannot convert empty
    // interval
    return false;
  }
  return true;
posix_interval:
  // ISO 8601 duration: P[n]Y[n]M[n]W[n]D[T[n]H[n]M[n]S]
  // M before T = months, M after T = minutes.
  {
    bool in_time_section = false;
    bool parsed_any = false;
    while (pos < len) {
      char c = str[pos];
      if (c == 'T' || c == 't') {
        in_time_section = true;
        pos++;
        continue;
      }
      // parse a signed number (optionally with fractional part)
      bool neg = false;
      if (c == '-') {
        neg = true;
        pos++;
      } else if (c == '+') {
        pos++;
      }
      if (pos >= len || !absl::ascii_isdigit(str[pos])) {
        return false;
      }
      int64_t num = 0;
      while (pos < len && absl::ascii_isdigit(str[pos])) {
        const int64_t digit = str[pos] - '0';
        if (num > (std::numeric_limits<int64_t>::max() - digit) / 10)
          [[unlikely]] {
          AssignFieldOverflowErrorOrThrow(input, error_message);
          return false;
        }
        num = num * 10 + digit;
        pos++;
      }
      int64_t digits = 0;
      idx_t digit_count = 0;
      if (pos < len && str[pos] == '.') {
        const idx_t digits_start = ++pos;
        for (; pos < len && absl::ascii_isdigit(str[pos]); ++pos) {
          if (pos - digits_start < MAX_EXACT_FRACTION_DIGITS) {
            digits = digits * 10 + (str[pos] - '0');
          }
        }
        digit_count = pos - digits_start;
      }
      if (neg) {
        num = -num;
        digits = -digits;
      }
      if (pos >= len) {
        return false;
      }
      DatePartSpecifier part;
      bool added;
      switch (str[pos++]) {
        case 'Y':
        case 'y':
          part = DatePartSpecifier::YEAR;
          added = !in_time_section &&
                  IntervalTryAddition<int32_t>(input, result.months, num,
                                               Interval::MONTHS_PER_YEAR,
                                               error_message);
          break;
        case 'M':
        case 'm':
          if (in_time_section) {
            part = DatePartSpecifier::MINUTE;
            added = IntervalTryAddition<int64_t>(input, result.micros, num,
                                                 Interval::MICROS_PER_MINUTE,
                                                 error_message);
          } else {
            part = DatePartSpecifier::MONTH;
            added = IntervalTryAddition<int32_t>(input, result.months, num, 1,
                                                 error_message);
          }
          break;
        case 'W':
        case 'w':
          part = DatePartSpecifier::WEEK;
          added = !in_time_section && IntervalTryAddition<int32_t>(
                                        input, result.days, num,
                                        Interval::DAYS_PER_WEEK, error_message);
          break;
        case 'D':
        case 'd':
          part = DatePartSpecifier::DAY;
          added =
            !in_time_section && IntervalTryAddition<int32_t>(
                                  input, result.days, num, 1, error_message);
          break;
        case 'H':
        case 'h':
          part = DatePartSpecifier::HOUR;
          added = in_time_section &&
                  IntervalTryAddition<int64_t>(input, result.micros, num,
                                               Interval::MICROS_PER_HOUR,
                                               error_message);
          break;
        case 'S':
        case 's':
          part = DatePartSpecifier::SECOND;
          added = in_time_section && IntervalTryAddition<int64_t>(
                                       input, result.micros, num,
                                       Interval::MICROS_PER_SEC, error_message);
          break;
        default:
          return false;
      }
      if (added && digit_count != 0) {
        int64_t seconds_per_unit = 0;
        switch (part) {
          case DatePartSpecifier::DAY:
            seconds_per_unit = Interval::SECS_PER_DAY;
            break;
          case DatePartSpecifier::HOUR:
            seconds_per_unit = Interval::SECS_PER_HOUR;
            break;
          case DatePartSpecifier::MINUTE:
            seconds_per_unit = Interval::SECS_PER_MINUTE;
            break;
          case DatePartSpecifier::SECOND:
            seconds_per_unit = 1;
            break;
          default:
            break;
        }
        if (seconds_per_unit != 0 && digit_count <= MICROSECOND_DIGITS) {
          added = IntervalTryAddition<int64_t>(
            input, result.micros,
            digits *
              NumericHelper::POWERS_OF_TEN[MICROSECOND_DIGITS - digit_count],
            seconds_per_unit, error_message);
        } else {
          double fraction;
          if (digit_count <= MAX_EXACT_FRACTION_DIGITS) {
            fraction = static_cast<double>(digits) /
                       NumericHelper::DOUBLE_POWERS_OF_TEN[digit_count];
          } else {
            string_t frac_string(str + pos - digit_count - 2,
                                 UnsafeNumericCast<uint32_t>(digit_count + 1));
            fraction = Cast::Operation<string_t, double>(frac_string);
            if (neg) {
              fraction = -fraction;
            }
          }
          added = seconds_per_unit != 0
                    ? IntervalTryAddition<int64_t>(
                        input, result.micros, 0,
                        seconds_per_unit * Interval::MICROS_PER_SEC,
                        error_message, fraction)
                    : AddIntervalPart(input, result, part,
                                      std::string_view(str + pos - 1, 1), 0,
                                      fraction, error_message);
        }
      }
      if (!added) {
        return false;
      }
      parsed_any = true;
    }
    return parsed_any;
  }
}

std::string Interval::ToString(const interval_t& interval) {
  char buffer[IntervalToStringCast::MAX_LENGTH];
  idx_t length = IntervalToStringCast::Format(interval, buffer);
  return std::string(buffer, length);
}

int64_t Interval::GetMilli(const interval_t& val) {
  int64_t milli_month, milli_day, milli;
  if (!TryMultiplyOperator::Operation(
        (int64_t)val.months, Interval::MICROS_PER_MONTH / 1000, milli_month)) {
    throw ConversionException("Could not convert Interval to Milliseconds");
  }
  if (!TryMultiplyOperator::Operation(
        (int64_t)val.days, Interval::MICROS_PER_DAY / 1000, milli_day)) {
    throw ConversionException("Could not convert Interval to Milliseconds");
  }
  milli = val.micros / 1000;
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(milli, milli_month,
                                                            milli)) {
    throw ConversionException("Could not convert Interval to Milliseconds");
  }
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(milli, milli_day,
                                                            milli)) {
    throw ConversionException("Could not convert Interval to Milliseconds");
  }
  return milli;
}

bool Interval::TryGetMicro(const interval_t& val, int64_t& micro_total) {
  int64_t micro_month, micro_day;
  micro_total = val.micros;
  if (!TryMultiplyOperator::Operation(
        (int64_t)val.months, Interval::MICROS_PER_MONTH, micro_month)) {
    return false;
  }
  if (!TryMultiplyOperator::Operation((int64_t)val.days,
                                      Interval::MICROS_PER_DAY, micro_day)) {
    return false;
  }
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(
        micro_total, micro_month, micro_total)) {
    return false;
  }
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(
        micro_total, micro_day, micro_total)) {
    return false;
  }

  return true;
}

int64_t Interval::GetMicro(const interval_t& val) {
  int64_t micro_month, micro_day, micro_total;
  micro_total = val.micros;
  if (!TryMultiplyOperator::Operation((int64_t)val.months, MICROS_PER_MONTH,
                                      micro_month)) {
    throw ConversionException("Could not convert Month to Microseconds");
  }
  if (!TryMultiplyOperator::Operation((int64_t)val.days, MICROS_PER_DAY,
                                      micro_day)) {
    throw ConversionException("Could not convert Day to Microseconds");
  }
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(
        micro_total, micro_month, micro_total)) {
    throw ConversionException("Could not convert Interval to Microseconds");
  }
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(
        micro_total, micro_day, micro_total)) {
    throw ConversionException("Could not convert Interval to Microseconds");
  }

  return micro_total;
}

int64_t Interval::GetNanoseconds(const interval_t& val) {
  int64_t nano;
  const auto micro_total = GetMicro(val);
  if (!TryMultiplyOperator::Operation(micro_total, NANOS_PER_MICRO, nano)) {
    throw ConversionException("Could not convert Interval to Nanoseconds");
  }

  return nano;
}

interval_t Interval::GetAge(TimestampComponents ts1, TimestampComponents ts2,
                            bool is_negative) {
  // perform the differences
  auto year_diff = ts1.year - ts2.year;
  auto month_diff = ts1.month - ts2.month;
  auto day_diff = ts1.day - ts2.day;

  auto hour_diff = ts1.hour - ts2.hour;
  auto min_diff = ts1.minute - ts2.minute;
  auto sec_diff = ts1.second - ts2.second;
  auto micros_diff = ts1.microsecond - ts2.microsecond;

  // flip sign if necessary
  bool sign_flipped = false;
  if (is_negative) {
    year_diff = -year_diff;
    month_diff = -month_diff;
    day_diff = -day_diff;
    hour_diff = -hour_diff;
    min_diff = -min_diff;
    sec_diff = -sec_diff;
    micros_diff = -micros_diff;
    sign_flipped = true;
  }
  // now propagate any negative field into the next higher field
  while (micros_diff < 0) {
    micros_diff += MICROS_PER_SEC;
    sec_diff--;
  }
  while (sec_diff < 0) {
    sec_diff += SECS_PER_MINUTE;
    min_diff--;
  }
  while (min_diff < 0) {
    min_diff += MINS_PER_HOUR;
    hour_diff--;
  }
  while (hour_diff < 0) {
    hour_diff += HOURS_PER_DAY;
    day_diff--;
  }
  while (day_diff < 0) {
    if (is_negative) {
      day_diff += Date::IsLeapYear(ts1.year) ? Date::LEAP_DAYS[ts1.month]
                                             : Date::NORMAL_DAYS[ts1.month];
      month_diff--;
    } else {
      day_diff += Date::IsLeapYear(ts2.year) ? Date::LEAP_DAYS[ts2.month]
                                             : Date::NORMAL_DAYS[ts2.month];
      month_diff--;
    }
  }
  while (month_diff < 0) {
    month_diff += MONTHS_PER_YEAR;
    year_diff--;
  }

  // recover sign if necessary
  if (sign_flipped) {
    year_diff = -year_diff;
    month_diff = -month_diff;
    day_diff = -day_diff;
    hour_diff = -hour_diff;
    min_diff = -min_diff;
    sec_diff = -sec_diff;
    micros_diff = -micros_diff;
  }
  interval_t interval;
  interval.months = year_diff * MONTHS_PER_YEAR + month_diff;
  interval.days = day_diff;
  interval.micros =
    Time::FromTime(hour_diff, min_diff, sec_diff, micros_diff).value;

  return interval;
}

interval_t Interval::GetAge(timestamp_t timestamp_1, timestamp_t timestamp_2) {
  D_ASSERT(timestamp_1.IsFinite() && timestamp_2.IsFinite());

  auto ts_component1 = Timestamp::GetComponents(timestamp_1);
  auto ts_component2 = Timestamp::GetComponents(timestamp_2);

  return Interval::GetAge(ts_component1, ts_component2,
                          timestamp_1 < timestamp_2);
}

[[noreturn, gnu::noinline]] void Interval::ThrowInfiniteDifference() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Cannot subtract infinite timestamps"));
}

[[noreturn, gnu::noinline]] void Interval::ThrowDifferenceRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Timestamp difference is out of bounds"));
}

[[noreturn, gnu::noinline]] void Interval::ThrowMonthDayMillisRange() {
  throw InvalidInputException("a duration is out of range");
}

[[noreturn, gnu::noinline]] void Interval::ThrowInvertRange(
  interval_t interval) {
  if (interval.days == std::numeric_limits<int32_t>::min()) {
    throw OutOfRangeException("Interval days value out of range");
  }
  if (interval.micros == std::numeric_limits<int64_t>::min()) {
    throw OutOfRangeException("Interval micros value out of range");
  }
  throw OutOfRangeException("Interval months value out of range");
}

date_t Interval::Add(date_t left, interval_t right) {
  if (!left.IsFinite()) {
    return left;
  }
  date_t result;
  if (right.months != 0) {
    int32_t year, month, day;
    Date::Convert(left, year, month, day);
    int32_t year_diff = right.months / Interval::MONTHS_PER_YEAR;
    year += year_diff;
    month += right.months - year_diff * Interval::MONTHS_PER_YEAR;
    if (month > Interval::MONTHS_PER_YEAR) {
      year++;
      month -= Interval::MONTHS_PER_YEAR;
    } else if (month <= 0) {
      year--;
      month += Interval::MONTHS_PER_YEAR;
    }
    day = std::min<int32_t>(day, Date::MonthDays(year, month));
    result = Date::FromDate(year, month, day);
  } else {
    result = left;
  }
  if (right.days != 0) {
    if (!TryAddOperator::Operation(result.days, right.days, result.days)) {
      throw OutOfRangeException("Date out of range");
    }
  }
  if (right.micros != 0) {
    if (!TryAddOperator::Operation(
          result.days, int32_t(right.micros / Interval::MICROS_PER_DAY),
          result.days)) {
      throw OutOfRangeException("Date out of range");
    }
  }
  if (!result.IsFinite()) {
    throw OutOfRangeException("Date out of range");
  }
  return result;
}

dtime_t Interval::Add(dtime_t left, interval_t right, date_t& date) {
  int64_t diff = right.micros - ((right.micros / Interval::MICROS_PER_DAY) *
                                 Interval::MICROS_PER_DAY);
  left += diff;
  if (left.value >= Interval::MICROS_PER_DAY) {
    left.value -= Interval::MICROS_PER_DAY;
    date.days++;
  } else if (left.value < 0) {
    left.value += Interval::MICROS_PER_DAY;
    date.days--;
  }
  return left;
}

dtime_tz_t Interval::Add(dtime_tz_t left, interval_t right, date_t& date) {
  return dtime_tz_t(Interval::Add(left.time(), right, date), left.offset());
}

timestamp_t Interval::AddCalendar(timestamp_t left, interval_t right) {
  date_t date;
  dtime_t time;
  Timestamp::Convert(left, date, time);
  auto new_date = Interval::Add(date, right);
  auto new_time = Interval::Add(time, right, new_date);
  return Timestamp::FromDatetime(new_date, new_time);
}

}  // namespace duckdb
