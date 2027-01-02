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

#include "iresearch/types/date_part_specifier.hpp"

#include <absl/strings/ascii.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

bool TryGetDatePartSpecifier(std::string_view specifier_p,
                             DatePartSpecifier& result) {
  auto specifier = absl::AsciiStrToLower(specifier_p);
  if (specifier == "year" || specifier == "yr" || specifier == "y" ||
      specifier == "years" || specifier == "yrs") {
    result = DatePartSpecifier::YEAR;
  } else if (specifier == "month" || specifier == "mon" ||
             specifier == "months" || specifier == "mons") {
    result = DatePartSpecifier::MONTH;
  } else if (specifier == "day" || specifier == "days" || specifier == "d" ||
             specifier == "dayofmonth") {
    result = DatePartSpecifier::DAY;
  } else if (specifier == "decade" || specifier == "dec" ||
             specifier == "decades" || specifier == "decs") {
    result = DatePartSpecifier::DECADE;
  } else if (specifier == "century" || specifier == "cent" ||
             specifier == "centuries" || specifier == "c") {
    result = DatePartSpecifier::CENTURY;
  } else if (specifier == "millennium" || specifier == "mil" ||
             specifier == "millenniums" || specifier == "millennia" ||
             specifier == "mils" || specifier == "millenium") {
    result = DatePartSpecifier::MILLENNIUM;
  } else if (specifier == "microseconds" || specifier == "microsecond" ||
             specifier == "us" || specifier == "usec" || specifier == "usecs" ||
             specifier == "usecond" || specifier == "useconds") {
    result = DatePartSpecifier::MICROSECONDS;
  } else if (specifier == "milliseconds" || specifier == "millisecond" ||
             specifier == "ms" || specifier == "msec" || specifier == "msecs" ||
             specifier == "msecond" || specifier == "mseconds") {
    result = DatePartSpecifier::MILLISECONDS;
  } else if (specifier == "second" || specifier == "sec" ||
             specifier == "seconds" || specifier == "secs" ||
             specifier == "s") {
    result = DatePartSpecifier::SECOND;
  } else if (specifier == "minute" || specifier == "min" ||
             specifier == "minutes" || specifier == "mins" ||
             specifier == "m") {
    result = DatePartSpecifier::MINUTE;
  } else if (specifier == "hour" || specifier == "hr" || specifier == "hours" ||
             specifier == "hrs" || specifier == "h") {
    result = DatePartSpecifier::HOUR;
  } else if (specifier == "epoch") {
    // seconds since 1970-01-01
    result = DatePartSpecifier::EPOCH;
  } else if (specifier == "dow" || specifier == "dayofweek" ||
             specifier == "weekday") {
    // day of the week (Sunday = 0, Saturday = 6)
    result = DatePartSpecifier::DOW;
  } else if (specifier == "isodow") {
    // isodow (Monday = 1, Sunday = 7)
    result = DatePartSpecifier::ISODOW;
  } else if (specifier == "week" || specifier == "weeks" || specifier == "w" ||
             specifier == "weekofyear") {
    // ISO week number
    result = DatePartSpecifier::WEEK;
  } else if (specifier == "doy" || specifier == "dayofyear") {
    // day of the year (1-365/366)
    result = DatePartSpecifier::DOY;
  } else if (specifier == "quarter" || specifier == "quarters") {
    // quarter of the year (1-4)
    result = DatePartSpecifier::QUARTER;
  } else if (specifier == "yearweek") {
    // Combined isoyear and isoweek YYYYWW
    result = DatePartSpecifier::YEARWEEK;
  } else if (specifier == "isoyear") {
    // ISO year (first week of the year may be in previous year)
    result = DatePartSpecifier::ISOYEAR;
  } else if (specifier == "era") {
    result = DatePartSpecifier::ERA;
  } else if (specifier == "timezone") {
    result = DatePartSpecifier::TIMEZONE;
  } else if (specifier == "timezone_hour") {
    result = DatePartSpecifier::TIMEZONE_HOUR;
  } else if (specifier == "timezone_minute") {
    result = DatePartSpecifier::TIMEZONE_MINUTE;
  } else if (specifier == "julian" || specifier == "jd") {
    result = DatePartSpecifier::JULIAN_DAY;
  } else {
    return false;
  }
  return true;
}

DatePartSpecifier GetDatePartSpecifier(std::string_view specifier) {
  DatePartSpecifier result;
  if (!TryGetDatePartSpecifier(specifier, result)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("unit \"", specifier, "\" not recognized"),
      ERR_HINT("The units are microseconds, milliseconds, second, minute, "
               "hour, day, week, month, quarter, year, decade, century and "
               "millennium; extract() also takes epoch, dow, isodow, doy, "
               "isoyear, yearweek, era, julian, timezone, timezone_hour and "
               "timezone_minute."));
  }
  return result;
}

std::string_view DatePartUnaryFunctionName(DatePartSpecifier part) {
  switch (part) {
    case DatePartSpecifier::YEAR:
      return "year";
    case DatePartSpecifier::MONTH:
      return "month";
    case DatePartSpecifier::DAY:
      return "day";
    case DatePartSpecifier::DECADE:
      return "decade";
    case DatePartSpecifier::CENTURY:
      return "century";
    case DatePartSpecifier::MILLENNIUM:
      return "millennium";
    case DatePartSpecifier::MICROSECONDS:
      return "microsecond";
    case DatePartSpecifier::MILLISECONDS:
      return "millisecond";
    case DatePartSpecifier::SECOND:
      return "second";
    case DatePartSpecifier::MINUTE:
      return "minute";
    case DatePartSpecifier::HOUR:
      return "hour";
    case DatePartSpecifier::DOW:
      return "dayofweek";
    case DatePartSpecifier::ISODOW:
      return "isodow";
    case DatePartSpecifier::WEEK:
      return "week";
    case DatePartSpecifier::ISOYEAR:
      return "isoyear";
    case DatePartSpecifier::QUARTER:
      return "quarter";
    case DatePartSpecifier::DOY:
      return "dayofyear";
    case DatePartSpecifier::YEARWEEK:
      return "yearweek";
    case DatePartSpecifier::ERA:
      return "era";
    case DatePartSpecifier::TIMEZONE:
      return "timezone";
    case DatePartSpecifier::TIMEZONE_HOUR:
      return "timezone_hour";
    case DatePartSpecifier::TIMEZONE_MINUTE:
      return "timezone_minute";
    case DatePartSpecifier::EPOCH:
      return "epoch";
    case DatePartSpecifier::JULIAN_DAY:
      return "julian";
    case DatePartSpecifier::INVALID:
      break;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Unrecognized DatePartSpecifier in DatePartUnaryFunctionName"));
}

}  // namespace duckdb
