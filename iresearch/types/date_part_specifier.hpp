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

#include <langinfo.h>

#include "iresearch/utils/constants.hpp"

// <langinfo.h>, pulled in by libc++ locale support, defines ERA as a macro
#undef ERA

namespace duckdb {

enum class DatePartSpecifier : uint8_t {
  // BIGINT values
  YEAR,
  MONTH,
  DAY,
  DECADE,
  CENTURY,
  MILLENNIUM,
  MICROSECONDS,
  MILLISECONDS,
  SECOND,
  MINUTE,
  HOUR,
  DOW,
  ISODOW,
  WEEK,
  ISOYEAR,
  QUARTER,
  DOY,
  YEARWEEK,
  ERA,
  TIMEZONE,
  TIMEZONE_HOUR,
  TIMEZONE_MINUTE,

  // DOUBLE values
  EPOCH,
  JULIAN_DAY,

  // Invalid
  INVALID,

  // Type ranges
  BEGIN_BIGINT = YEAR,
  BEGIN_DOUBLE = EPOCH,
  BEGIN_INVALID = INVALID,
};

constexpr bool IsBigintDatepart(DatePartSpecifier part_code) {
  return size_t(part_code) < size_t(DatePartSpecifier::BEGIN_DOUBLE);
}

bool TryGetDatePartSpecifier(std::string_view specifier,
                             DatePartSpecifier& result);
DatePartSpecifier GetDatePartSpecifier(std::string_view specifier);
std::string_view DatePartUnaryFunctionName(DatePartSpecifier part);

}  // namespace duckdb
