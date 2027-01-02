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

#include "server/function/scalar/date/strftime_format.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

#include "iresearch/types/date.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/scalar/date/civil_read.hpp"
#include "server/function/scalar/date/civil_write.hpp"

namespace duckdb {

namespace civil = irs::civil;

static constexpr idx_t YEAR_DIGITS = 4;

static idx_t StrfTimepecifierSize(StrTimeSpecifier specifier) {
  switch (specifier) {
    case StrTimeSpecifier::ABBREVIATED_WEEKDAY_NAME:
    case StrTimeSpecifier::ABBREVIATED_MONTH_NAME:
      return 3;
    case StrTimeSpecifier::WEEKDAY_DECIMAL:
    case StrTimeSpecifier::WEEKDAY_ISO:
      return 1;
    case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
    case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
    case StrTimeSpecifier::HOUR_24_PADDED:
    case StrTimeSpecifier::HOUR_12_PADDED:
    case StrTimeSpecifier::MINUTE_PADDED:
    case StrTimeSpecifier::SECOND_PADDED:
    case StrTimeSpecifier::AM_PM:
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST:
    case StrTimeSpecifier::WEEK_NUMBER_ISO:
      return 2;
    case StrTimeSpecifier::NANOSECOND_PADDED:
      return 9;
    case StrTimeSpecifier::MICROSECOND_PADDED:
      return 6;
    case StrTimeSpecifier::MILLISECOND_PADDED:
      return 3;
    case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
      return 3;
    case StrTimeSpecifier::YEAR_DECIMAL:
    case StrTimeSpecifier::YEAR_ISO:
      return YEAR_DIGITS;
    default:
      return 0;
  }
}

static idx_t StrfTimeYearLength(int32_t year) {
  if (0 <= year && year <= 9999) {
    return YEAR_DIGITS;
  }
  return UnsafeNumericCast<idx_t>(
    NumericHelper::SignedLength<int32_t, uint32_t>(year));
}

void StrTimeFormat::AddLiteral(std::string literal) {
  constant_size += literal.size();
  literals.push_back(std::move(literal));
}

void StrTimeFormat::AddFormatSpecifier(std::string preceding_literal,
                                       StrTimeSpecifier specifier) {
  AddLiteral(std::move(preceding_literal));
  specifiers.push_back(specifier);
}

void StrfTimeFormat::AddFormatSpecifier(std::string preceding_literal,
                                        StrTimeSpecifier specifier) {
  switch (specifier) {
    case StrTimeSpecifier::ABBREVIATED_WEEKDAY_NAME:
    case StrTimeSpecifier::FULL_WEEKDAY_NAME:
    case StrTimeSpecifier::WEEKDAY_DECIMAL:
    case StrTimeSpecifier::WEEKDAY_ISO:
      uses_weekday = true;
      break;
    case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
    case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL:
      uses_day_of_year = true;
      break;
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST:
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
      uses_weekday = true;
      uses_day_of_year = true;
      break;
    case StrTimeSpecifier::WEEK_NUMBER_ISO:
    case StrTimeSpecifier::YEAR_ISO:
      uses_iso_week = true;
      break;
    default:
      break;
  }
  idx_t specifier_size = StrfTimepecifierSize(specifier);
  if (specifier_size == 0) {
    // variable length specifier
    var_length_specifiers.push_back(specifier);
  } else {
    // constant size specifier
    constant_size += specifier_size;
  }
  StrTimeFormat::AddFormatSpecifier(std::move(preceding_literal), specifier);
}

idx_t StrfTimeFormat::GetSpecifierLength(StrTimeSpecifier specifier,
                                         const StrfTimeParts& parts,
                                         std::string_view tz_name) {
  switch (specifier) {
    case StrTimeSpecifier::FULL_WEEKDAY_NAME:
      return Date::DAY_NAMES[parts.iso_weekday % 7].GetSize();
    case StrTimeSpecifier::FULL_MONTH_NAME:
      return Date::MONTH_NAMES[parts.month - 1].GetSize();
    case StrTimeSpecifier::MONTH_DECIMAL:
      return parts.month >= 10 ? 2 : 1;
    case StrTimeSpecifier::UTC_OFFSET:
      // ±HH or ±HH:MM or ±HH:MM:SS
      if (parts.utc_offset % Interval::SECS_PER_MINUTE) {
        return 9;
      }
      return parts.utc_offset % Interval::SECS_PER_HOUR ? 6 : 3;
    case StrTimeSpecifier::TZ_NAME:
      return tz_name.size();
    case StrTimeSpecifier::HOUR_24_DECIMAL:
    case StrTimeSpecifier::HOUR_12_DECIMAL:
    case StrTimeSpecifier::MINUTE_DECIMAL:
    case StrTimeSpecifier::SECOND_DECIMAL: {
      // time specifiers
      idx_t len = 1;
      int32_t hour = parts.hour, min = parts.minute, sec = parts.second;
      switch (specifier) {
        case StrTimeSpecifier::HOUR_24_DECIMAL:
          len += hour >= 10;
          break;
        case StrTimeSpecifier::HOUR_12_DECIMAL:
          hour = hour % 12;
          if (hour == 0) {
            hour = 12;
          }
          len += hour >= 10;
          break;
        case StrTimeSpecifier::MINUTE_DECIMAL:
          len += min >= 10;
          break;
        case StrTimeSpecifier::SECOND_DECIMAL:
          len += sec >= 10;
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Time specifier mismatch"));
      }
      return len;
    }
    case StrTimeSpecifier::DAY_OF_MONTH:
      return UnsafeNumericCast<idx_t>(NumericHelper::UnsignedLength<uint32_t>(
        UnsafeNumericCast<uint32_t>(parts.day)));
    case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL:
      return UnsafeNumericCast<idx_t>(NumericHelper::UnsignedLength<uint32_t>(
        UnsafeNumericCast<uint32_t>(parts.day_of_year)));
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
      return UnsafeNumericCast<idx_t>(NumericHelper::UnsignedLength<uint32_t>(
        UnsafeNumericCast<uint32_t>(std::abs(parts.year) % 100)));
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unimplemented specifier for GetSpecifierLength"));
  }
}

//! Returns the total length of the date formatted by this format specifier
idx_t StrfTimeFormat::GetLength(const StrfTimeParts& parts,
                                std::string_view tz_name) const {
  const bool four_digits = 0 < parts.year && parts.year < 9999;
  if (four_digits && var_length_specifiers.empty()) {
    return constant_size;
  }
  idx_t size = constant_size;
  if (!four_digits) {
    for (const auto specifier : specifiers) {
      if (specifier == StrTimeSpecifier::YEAR_DECIMAL) {
        size = size - YEAR_DIGITS + StrfTimeYearLength(parts.year);
      } else if (specifier == StrTimeSpecifier::YEAR_ISO) {
        size = size - YEAR_DIGITS + StrfTimeYearLength(parts.iso_year);
      }
    }
  }
  for (auto& specifier : var_length_specifiers) {
    size += GetSpecifierLength(specifier, parts, tz_name);
  }
  return size;
}

char* StrfTimeFormat::WriteString(char* target, const string_t& str) const {
  idx_t size = str.GetSize();
  memcpy(target, str.GetData(), size);
  return target + size;
}

// write a value in the range of 0..99 unpadded (e.g. "1", "2", ... "98", "99")
char* StrfTimeFormat::Write2(char* target, uint8_t value) const {
  D_ASSERT(value < 100);
  if (value >= 10) {
    return WritePadded2(target, value);
  } else {
    *target = char(uint8_t('0') + value);
    return target + 1;
  }
}

// write a value in the range of 0..99 padded to 2 digits
char* StrfTimeFormat::WritePadded2(char* target, uint32_t value) const {
  D_ASSERT(value < 100);
  memcpy(target, fmt::detail::digits2(value), 2);
  return target + 2;
}

// write a value in the range of 0..999 padded
char* StrfTimeFormat::WritePadded3(char* target, uint32_t value) const {
  D_ASSERT(value < 1000);
  if (value >= 100) {
    WritePadded2(target + 1, value % 100);
    *target = char(uint8_t('0') + value / 100);
    return target + 3;
  } else {
    *target = '0';
    target++;
    return WritePadded2(target, value);
  }
}

// write a value in the range of 0..999999... padded to the given number of
// digits
char* StrfTimeFormat::WritePadded(char* target, uint32_t value,
                                  size_t padding) const {
  D_ASSERT(padding > 1);
  const auto width = padding;
  if (padding % 2) {
    uint32_t decimals = value % 1000u;
    WritePadded3(target + padding - 3, decimals);
    value /= 1000;
    padding -= 3;
  }
  for (size_t i = 0; i < padding / 2; i++) {
    uint32_t decimals = value % 100u;
    WritePadded2(target + padding - 2 * (i + 1), decimals);
    value /= 100;
  }
  return target + width;
}

char* StrfTimeFormat::WriteYear(char* target, int32_t year) const {
  if (0 <= year && year <= 9999) {
    return WritePadded(target, UnsafeNumericCast<uint32_t>(year), YEAR_DIGITS);
  }
  const auto end = target + StrfTimeYearLength(year);
  NumericHelper::FormatUnsigned(std::abs(year), end);
  if (year < 0) {
    *target = '-';
  }
  return end;
}

char* StrfTimeFormat::WriteSpecifier(StrTimeSpecifier specifier,
                                     const StrfTimeParts& parts,
                                     std::string_view tz_name,
                                     char* target) const {
  const auto week_of_year = [&](bool monday_first) {
    return UnsafeNumericCast<uint32_t>(Date::WeekNumberRegular(
      parts.day_of_year, parts.iso_weekday, monday_first));
  };
  switch (specifier) {
    case StrTimeSpecifier::ABBREVIATED_WEEKDAY_NAME:
      return WriteString(target,
                         Date::DAY_NAMES_ABBREVIATED[parts.iso_weekday % 7]);
    case StrTimeSpecifier::FULL_WEEKDAY_NAME:
      return WriteString(target, Date::DAY_NAMES[parts.iso_weekday % 7]);
    case StrTimeSpecifier::WEEKDAY_DECIMAL:
      *target++ = char('0' + parts.iso_weekday % 7);
      break;
    case StrTimeSpecifier::WEEKDAY_ISO:
      *target++ = char('0' + parts.iso_weekday);
      break;
    case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
      target =
        WritePadded3(target, UnsafeNumericCast<uint32_t>(parts.day_of_year));
      break;
    case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL: {
      const auto doy = UnsafeNumericCast<uint32_t>(parts.day_of_year);
      target += NumericHelper::UnsignedLength<uint32_t>(doy);
      NumericHelper::FormatUnsigned(doy, target);
      break;
    }
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST:
      target = WritePadded2(target, week_of_year(true));
      break;
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
      target = WritePadded2(target, week_of_year(false));
      break;
    case StrTimeSpecifier::WEEK_NUMBER_ISO:
      target =
        WritePadded2(target, UnsafeNumericCast<uint32_t>(parts.iso_week));
      break;
    case StrTimeSpecifier::YEAR_ISO:
      target = WriteYear(target, parts.iso_year);
      break;
    case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
      target = WritePadded2(target, UnsafeNumericCast<uint32_t>(parts.day));
      break;
    case StrTimeSpecifier::ABBREVIATED_MONTH_NAME:
      return WriteString(target,
                         Date::MONTH_NAMES_ABBREVIATED[parts.month - 1]);
    case StrTimeSpecifier::FULL_MONTH_NAME:
      return WriteString(target, Date::MONTH_NAMES[parts.month - 1]);
    case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
      target = WritePadded2(target, UnsafeNumericCast<uint32_t>(parts.month));
      break;
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
      target = WritePadded2(
        target, UnsafeNumericCast<uint32_t>(std::abs(parts.year) % 100));
      break;
    case StrTimeSpecifier::YEAR_DECIMAL:
      target = WriteYear(target, parts.year);
      break;
    case StrTimeSpecifier::HOUR_24_PADDED: {
      target = WritePadded2(target, UnsafeNumericCast<uint32_t>(parts.hour));
      break;
    }
    case StrTimeSpecifier::HOUR_12_PADDED: {
      int hour = parts.hour % 12;
      if (hour == 0) {
        hour = 12;
      }
      target = WritePadded2(target, UnsafeNumericCast<uint32_t>(hour));
      break;
    }
    case StrTimeSpecifier::AM_PM:
      *target++ = parts.hour >= 12 ? 'P' : 'A';
      *target++ = 'M';
      break;
    case StrTimeSpecifier::MINUTE_PADDED: {
      target = WritePadded2(target, UnsafeNumericCast<uint32_t>(parts.minute));
      break;
    }
    case StrTimeSpecifier::SECOND_PADDED:
      target = WritePadded2(target, UnsafeNumericCast<uint32_t>(parts.second));
      break;
    case StrTimeSpecifier::NANOSECOND_PADDED:
      target = WritePadded(target, UnsafeNumericCast<uint32_t>(parts.nanos), 9);
      break;
    case StrTimeSpecifier::MICROSECOND_PADDED:
      target = WritePadded(
        target,
        UnsafeNumericCast<uint32_t>(parts.nanos / Interval::NANOS_PER_MICRO),
        6);
      break;
    case StrTimeSpecifier::MILLISECOND_PADDED:
      target = WritePadded3(target, UnsafeNumericCast<uint32_t>(
                                      parts.nanos / Interval::NANOS_PER_MSEC));
      break;
    case StrTimeSpecifier::UTC_OFFSET:
      target += Time::WriteUTCOffset(parts.utc_offset, target);
      break;
    case StrTimeSpecifier::TZ_NAME:
      return absl::c_copy(tz_name, target);
    case StrTimeSpecifier::DAY_OF_MONTH: {
      target = Write2(target, UnsafeNumericCast<uint8_t>(parts.day % 100));
      break;
    }
    case StrTimeSpecifier::MONTH_DECIMAL: {
      target = Write2(target, UnsafeNumericCast<uint8_t>(parts.month));
      break;
    }
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY: {
      target =
        Write2(target, UnsafeNumericCast<uint8_t>(std::abs(parts.year) % 100));
      break;
    }
    case StrTimeSpecifier::HOUR_24_DECIMAL: {
      target = Write2(target, UnsafeNumericCast<uint8_t>(parts.hour));
      break;
    }
    case StrTimeSpecifier::HOUR_12_DECIMAL: {
      int hour = parts.hour % 12;
      if (hour == 0) {
        hour = 12;
      }
      target = Write2(target, UnsafeNumericCast<uint8_t>(hour));
      break;
    }
    case StrTimeSpecifier::MINUTE_DECIMAL: {
      target = Write2(target, UnsafeNumericCast<uint8_t>(parts.minute));
      break;
    }
    case StrTimeSpecifier::SECOND_DECIMAL: {
      target = Write2(target, UnsafeNumericCast<uint8_t>(parts.second));
      break;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented specifier for strftime"));
  }
  return target;
}

void StrfTimeFormat::WriteRow(const StrfTimeParts& parts,
                              std::string_view tz_name, char* target) const {
  D_ASSERT(specifiers.size() + 1 == literals.size());
  idx_t i;
  for (i = 0; i < specifiers.size(); i++) {
    // first copy the current literal
    memcpy(target, literals[i].c_str(), literals[i].size());
    target += literals[i].size();
    // now copy the specifier
    target = WriteSpecifier(specifiers[i], parts, tz_name, target);
  }
  // copy the final literal into the target
  memcpy(target, literals[i].c_str(), literals[i].size());
}

StrfTimeParts StrfTimeFormat::PartsOf(date_t date, dtime_t time, int32_t nanos,
                                      int32_t offset) const {
  StrfTimeParts parts;
  Date::Convert(date, parts.year, parts.month, parts.day);
  int32_t micros;
  Time::Convert(time, parts.hour, parts.minute, parts.second, micros);
  parts.nanos =
    UnsafeNumericCast<int32_t>(micros * Interval::NANOS_PER_MICRO + nanos);
  parts.utc_offset = offset;
  if (uses_weekday) {
    parts.iso_weekday = Date::ExtractISODayOfTheWeek(date);
  }
  if (uses_day_of_year) {
    parts.day_of_year = Date::ExtractDayOfTheYear(date);
  }
  if (uses_iso_week) {
    Date::ExtractISOYearWeek(date, parts.iso_year, parts.iso_week);
  }
  return parts;
}

template<typename T>
StrfTimeParts StrfTimeFormat::PartsOf(T input) const {
  if constexpr (std::is_same_v<T, date_t>) {
    return PartsOf(input, dtime_t{0}, 0, 0);
  } else {
    date_t date;
    dtime_t time;
    int32_t nanos = 0;
    if constexpr (std::is_same_v<T, timestamp_ns_t>) {
      Timestamp::Convert(input, date, time, nanos);
    } else {
      Timestamp::Convert(input, date, time);
    }
    return PartsOf(date, time, nanos, 0);
  }
}

string_t StrfTimeFormat::FormatRow(date_t date, dtime_t time, int32_t nanos,
                                   int32_t offset, std::string_view tz_name,
                                   StringHeap& heap) const {
  return FormatRow(PartsOf(date, time, nanos, offset), tz_name, heap);
}

std::string StrfTimeFormat::Format(timestamp_t timestamp,
                                   const std::string& format_str) {
  StrfTimeFormat format;
  format.ParseFormatSpecifier(format_str, format);

  const auto parts = format.PartsOf(timestamp);
  std::string result;
  result.resize_and_overwrite(format.GetLength(parts, {}),
                              [&](char* buffer, size_t size) {
                                format.WriteRow(parts, {}, buffer);
                                return size;
                              });
  return result;
}

std::string StrTimeFormat::ParseFormatSpecifier(std::string_view format_string,
                                                StrTimeFormat& format) {
  if (format_string.empty()) {
    return "Empty format string";
  }
  format.format_specifier = format_string;
  format.specifiers.clear();
  format.literals.clear();
  format.numeric_width.clear();
  format.constant_size = 0;
  const auto count = static_cast<size_t>(absl::c_count(format_string, '%'));
  format.specifiers.reserve(count);
  format.literals.reserve(count + 1);
  idx_t pos = 0;
  std::string current_literal;
  for (idx_t i = 0; i < format_string.size(); i++) {
    if (format_string[i] == '%') {
      if (i + 1 == format_string.size()) {
        return "Trailing format character %";
      }
      if (i > pos) {
        // push the previous string to the current literal
        current_literal.append(format_string, pos, i - pos);
      }
      char format_char = format_string[++i];
      if (format_char == '%') {
        // special case: %%
        // set the pos for the next literal and continue
        pos = i;
        continue;
      }
      StrTimeSpecifier specifier;
      if (format_char == '-' && i + 1 < format_string.size()) {
        format_char = format_string[++i];
        switch (format_char) {
          case 'd':
            specifier = StrTimeSpecifier::DAY_OF_MONTH;
            break;
          case 'm':
            specifier = StrTimeSpecifier::MONTH_DECIMAL;
            break;
          case 'y':
            specifier = StrTimeSpecifier::YEAR_WITHOUT_CENTURY;
            break;
          case 'H':
            specifier = StrTimeSpecifier::HOUR_24_DECIMAL;
            break;
          case 'I':
            specifier = StrTimeSpecifier::HOUR_12_DECIMAL;
            break;
          case 'M':
            specifier = StrTimeSpecifier::MINUTE_DECIMAL;
            break;
          case 'S':
            specifier = StrTimeSpecifier::SECOND_DECIMAL;
            break;
          case 'j':
            specifier = StrTimeSpecifier::DAY_OF_YEAR_DECIMAL;
            break;
          default:
            return absl::StrCat("Unrecognized format for strftime/strptime: %-",
                                std::string_view(&format_char, 1));
        }
      } else {
        switch (format_char) {
          case 'a':
            specifier = StrTimeSpecifier::ABBREVIATED_WEEKDAY_NAME;
            break;
          case 'A':
            specifier = StrTimeSpecifier::FULL_WEEKDAY_NAME;
            break;
          case 'w':
            specifier = StrTimeSpecifier::WEEKDAY_DECIMAL;
            break;
          case 'u':
            specifier = StrTimeSpecifier::WEEKDAY_ISO;
            break;
          case 'd':
            specifier = StrTimeSpecifier::DAY_OF_MONTH_PADDED;
            break;
          case 'h':
          case 'b':
            specifier = StrTimeSpecifier::ABBREVIATED_MONTH_NAME;
            break;
          case 'B':
            specifier = StrTimeSpecifier::FULL_MONTH_NAME;
            break;
          case 'm':
            specifier = StrTimeSpecifier::MONTH_DECIMAL_PADDED;
            break;
          case 'y':
            specifier = StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED;
            break;
          case 'Y':
            specifier = StrTimeSpecifier::YEAR_DECIMAL;
            break;
          case 'G':
            specifier = StrTimeSpecifier::YEAR_ISO;
            break;
          case 'H':
            specifier = StrTimeSpecifier::HOUR_24_PADDED;
            break;
          case 'I':
            specifier = StrTimeSpecifier::HOUR_12_PADDED;
            break;
          case 'p':
            specifier = StrTimeSpecifier::AM_PM;
            break;
          case 'M':
            specifier = StrTimeSpecifier::MINUTE_PADDED;
            break;
          case 'S':
            specifier = StrTimeSpecifier::SECOND_PADDED;
            break;
          case 'n':
            specifier = StrTimeSpecifier::NANOSECOND_PADDED;
            break;
          case 'f':
            specifier = StrTimeSpecifier::MICROSECOND_PADDED;
            break;
          case 'g':
            specifier = StrTimeSpecifier::MILLISECOND_PADDED;
            break;
          case 'z':
            specifier = StrTimeSpecifier::UTC_OFFSET;
            break;
          case 'Z':
            specifier = StrTimeSpecifier::TZ_NAME;
            break;
          case 'j':
            specifier = StrTimeSpecifier::DAY_OF_YEAR_PADDED;
            break;
          case 'U':
            specifier = StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST;
            break;
          case 'W':
            specifier = StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST;
            break;
          case 'V':
            specifier = StrTimeSpecifier::WEEK_NUMBER_ISO;
            break;
          case 'c':
          case 'x':
          case 'X':
          case 'T': {
            std::string subformat;
            if (format_char == 'c') {
              // %c: Locale's appropriate date and time representation.
              // we push the ISO timestamp representation here
              subformat = "%Y-%m-%d %H:%M:%S";
            } else if (format_char == 'x') {
              // %x - Locale's appropriate date representation.
              // we push the ISO date format here
              subformat = "%Y-%m-%d";
            } else if (format_char == 'X' || format_char == 'T') {
              // %X - Locale's appropriate time representation.
              // we push the ISO time format here
              subformat = "%H:%M:%S";
            }
            // parse the subformat in a separate format specifier
            StrfTimeFormat locale_format;
            std::string error =
              StrTimeFormat::ParseFormatSpecifier(subformat, locale_format);
            if (!error.empty()) {
              THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                              ERR_MSG("Failed to bind sub-format specifier \"",
                                      subformat, "\": ", error));
            }
            // add the previous literal to the first literal of the subformat
            locale_format.literals[0] =
              std::move(current_literal) + locale_format.literals[0];
            current_literal = "";
            // now push the subformat into the current format specifier
            for (idx_t i = 0; i < locale_format.specifiers.size(); i++) {
              format.AddFormatSpecifier(std::move(locale_format.literals[i]),
                                        locale_format.specifiers[i]);
            }
            pos = i + 1;
            continue;
          }
          default:
            return absl::StrCat("Unrecognized format for strftime/strptime: %",
                                std::string_view(&format_char, 1));
        }
      }
      format.AddFormatSpecifier(std::move(current_literal), specifier);
      current_literal = "";
      pos = i + 1;
    }
  }
  // add the final literal
  if (pos < format_string.size()) {
    current_literal.append(format_string, pos);
  }
  format.AddLiteral(std::move(current_literal));
  format.Finish();
  return std::string();
}

void StrTimeFormat::ParseOrThrow(std::string_view format_string,
                                 StrTimeFormat& format,
                                 QueryLocation location) {
  const auto error = ParseFormatSpecifier(format_string, format);
  if (!error.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
      ERR_MSG("Failed to parse format specifier ", format_string, ": ", error),
      CURSOR_POS(location));
  }
}

static std::optional<civil::DigitRun> DigitsOf(StrTimeSpecifier specifier) {
  switch (specifier) {
    case StrTimeSpecifier::YEAR_DECIMAL:
      return civil::kFullYear;
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
      return civil::kShortYear;
    case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
      return civil::kMonth;
    case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
      return civil::kDayOfMonth;
    case StrTimeSpecifier::HOUR_24_PADDED:
      return civil::kHour;
    case StrTimeSpecifier::HOUR_12_PADDED:
      return civil::DigitRun{civil::Word::kClock, 6, 2};
    case StrTimeSpecifier::MINUTE_PADDED:
      return civil::kMinute;
    case StrTimeSpecifier::SECOND_PADDED:
      return civil::kSecond;
    case StrTimeSpecifier::MICROSECOND_PADDED:
      return civil::DigitRun{civil::Word::kFraction, 0, 6};
    case StrTimeSpecifier::MILLISECOND_PADDED:
      return civil::DigitRun{civil::Word::kFraction, 0, 3};
    case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
      return civil::DigitRun{civil::Word::kDay, 1, 3};
    case StrTimeSpecifier::WEEKDAY_ISO:
      return civil::DigitRun{civil::Word::kDay, 5, 1};
    case StrTimeSpecifier::YEAR_ISO:
      return civil::DigitRun{civil::Word::kWeek, 0, 4};
    case StrTimeSpecifier::WEEK_NUMBER_ISO:
      return civil::DigitRun{civil::Word::kWeek, 4, 2};
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
      return civil::DigitRun{civil::Word::kYearDay, 4, 2};
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST:
      return civil::DigitRun{civil::Word::kYearDay, 6, 2};
    default:
      return std::nullopt;
  }
}

namespace {

struct NamedPart {
  civil::PartValues values;
  int32_t StrfTimeParts::* part;
};

std::optional<NamedPart> NamedPartOf(StrTimeSpecifier specifier) {
  switch (specifier) {
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
      return NamedPart{{civil::Word::kDate, 1, 0, 99}, &StrfTimeParts::year};
    case StrTimeSpecifier::MONTH_DECIMAL:
    case StrTimeSpecifier::ABBREVIATED_MONTH_NAME:
    case StrTimeSpecifier::FULL_MONTH_NAME:
      return NamedPart{{civil::Word::kDate, 2, 1, 12}, &StrfTimeParts::month};
    case StrTimeSpecifier::DAY_OF_MONTH:
      return NamedPart{{civil::Word::kDate, 3, 1, 31}, &StrfTimeParts::day};
    case StrTimeSpecifier::ABBREVIATED_WEEKDAY_NAME:
    case StrTimeSpecifier::FULL_WEEKDAY_NAME:
    case StrTimeSpecifier::WEEKDAY_DECIMAL:
      return NamedPart{{civil::Word::kDay, 2, 1, 7},
                       &StrfTimeParts::iso_weekday};
    case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL:
      return NamedPart{{civil::Word::kYearDay, 0, 1, 366},
                       &StrfTimeParts::day_of_year};
    case StrTimeSpecifier::HOUR_24_DECIMAL:
    case StrTimeSpecifier::HOUR_12_DECIMAL:
    case StrTimeSpecifier::AM_PM:
      return NamedPart{{civil::Word::kClock, 0, 0, 23}, &StrfTimeParts::hour};
    case StrTimeSpecifier::MINUTE_DECIMAL:
      return NamedPart{{civil::Word::kClock, 1, 0, 59}, &StrfTimeParts::minute};
    case StrTimeSpecifier::SECOND_DECIMAL:
      return NamedPart{{civil::Word::kClock, 2, 0, 59}, &StrfTimeParts::second};
    default:
      return std::nullopt;
  }
}

}  // namespace

bool StrfTimeFormat::AddToPlan(civil::WritePlanner& planner,
                               StrTimeSpecifier specifier, int32_t offset,
                               std::string_view tz_name) const {
  if (const auto digits = DigitsOf(specifier)) {
    return planner.AddDigits(*digits);
  }
  if (const auto named = NamedPartOf(specifier)) {
    planner.AddNames(named->values, [&](int32_t value, char* target) {
      StrfTimeParts parts;
      parts.*named->part = value;
      return WriteSpecifier(specifier, parts, {}, target);
    });
    return true;
  }
  if (specifier == StrTimeSpecifier::NANOSECOND_PADDED) {
    return planner.AddDigits({civil::Word::kFraction, 0, 6}) &&
           planner.AddDigits({civil::Word::kNano, 1, 3});
  }
  if (specifier == StrTimeSpecifier::UTC_OFFSET) {
    planner.AddText(Time::UTCOffsetText(offset));
    return true;
  }
  if (specifier == StrTimeSpecifier::TZ_NAME) {
    planner.AddText(tz_name);
    return true;
  }
  return false;
}

std::optional<civil::WritePlan> StrfTimeFormat::MakePlan(
  int32_t offset, std::string_view tz_name) const {
  civil::WritePlanner planner;
  for (idx_t i = 0; i < specifiers.size(); i++) {
    planner.AddText(literals[i]);
    if (!AddToPlan(planner, specifiers[i], offset, tz_name)) {
      return std::nullopt;
    }
  }
  planner.AddText(literals.back());
  return std::move(planner).Plan();
}

void StrfTimeFormat::KeepPlan() {
  if (auto made = MakePlan(0, {})) {
    plan = std::make_shared<const civil::WritePlan>(*std::move(made));
  }
}

template<typename T>
void StrfTimeFormat::ConvertVector(const Vector& input, Vector& result) const {
  D_ASSERT(result.GetType().id() == LogicalTypeId::VARCHAR);
  auto& heap = StringVector::GetStringHeap(result);
  const auto write_row = [&](T value) {
    if (!value.IsFinite()) {
      return heap.AddString(Date::ToInfinity(value));
    }
    return FormatRow(PartsOf(value), {}, heap);
  };
  if (!plan || input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    UnaryExecutor::Execute<T, string_t>(input, result, write_row);
    return;
  }
  civil::WriteVector<T>(
    input, input.size(), result, civil::NeedsNanos(plan.get()),
    [&](civil::RowWriter& writer, const T* values, civil::BatchRows rows,
        string_t* texts) {
      writer.Write(plan.get(), rows.count, texts,
                   [&](size_t row) { return write_row(values[row]); });
    });
}

void StrfTimeFormat::ConvertDateVector(const Vector& input,
                                       Vector& result) const {
  D_ASSERT(input.GetType().id() == LogicalTypeId::DATE);
  ConvertVector<date_t>(input, result);
}

void StrfTimeFormat::ConvertTimestampVector(const Vector& input,
                                            Vector& result) const {
  D_ASSERT(input.GetType().id() == LogicalTypeId::TIMESTAMP ||
           input.GetType().id() == LogicalTypeId::TIMESTAMP_TZ);
  ConvertVector<timestamp_t>(input, result);
}

void StrfTimeFormat::ConvertTimestampNSVector(const Vector& input,
                                              Vector& result) const {
  D_ASSERT(input.GetType().id() == LogicalTypeId::TIMESTAMP_NS ||
           input.GetType().id() == LogicalTypeId::TIMESTAMP_TZ_NS);
  ConvertVector<timestamp_ns_t>(input, result);
}

void StrpTimeFormat::AddFormatSpecifier(std::string preceding_literal,
                                        StrTimeSpecifier specifier) {
  numeric_width.push_back(NumericSpecifierWidth(specifier));
  StrTimeFormat::AddFormatSpecifier(std::move(preceding_literal), specifier);
}

int StrpTimeFormat::NumericSpecifierWidth(StrTimeSpecifier specifier) {
  switch (specifier) {
    case StrTimeSpecifier::WEEKDAY_DECIMAL:
    case StrTimeSpecifier::WEEKDAY_ISO:
      return 1;
    case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
    case StrTimeSpecifier::DAY_OF_MONTH:
    case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
    case StrTimeSpecifier::MONTH_DECIMAL:
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
    case StrTimeSpecifier::HOUR_24_PADDED:
    case StrTimeSpecifier::HOUR_24_DECIMAL:
    case StrTimeSpecifier::HOUR_12_PADDED:
    case StrTimeSpecifier::HOUR_12_DECIMAL:
    case StrTimeSpecifier::MINUTE_PADDED:
    case StrTimeSpecifier::MINUTE_DECIMAL:
    case StrTimeSpecifier::SECOND_PADDED:
    case StrTimeSpecifier::SECOND_DECIMAL:
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST:
    case StrTimeSpecifier::WEEK_NUMBER_ISO:
      return 2;
    case StrTimeSpecifier::MILLISECOND_PADDED:
    case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
    case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL:
      return 3;
    case StrTimeSpecifier::YEAR_DECIMAL:
    case StrTimeSpecifier::YEAR_ISO:
      return 4;
    case StrTimeSpecifier::MICROSECOND_PADDED:
      return 6;
    case StrTimeSpecifier::NANOSECOND_PADDED:
      return 9;
    default:
      return -1;
  }
}

static constexpr uint8_t FIRST_YEAR_OF_1900S = 69;

static bool PlanSpecifier(civil::ReadPlanner& planner,
                          StrTimeSpecifier specifier, uint8_t fraction_digits) {
  switch (specifier) {
    case StrTimeSpecifier::YEAR_DECIMAL:
      return planner.AddDigits(civil::kFullYear);
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
      return planner.AddDigits(civil::kShortYear);
    case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
    case StrTimeSpecifier::MONTH_DECIMAL:
      return planner.AddDigits(civil::kMonth);
    case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
    case StrTimeSpecifier::DAY_OF_MONTH:
      return planner.AddDigits(civil::kDayOfMonth);
    case StrTimeSpecifier::HOUR_12_PADDED:
    case StrTimeSpecifier::HOUR_12_DECIMAL:
    case StrTimeSpecifier::HOUR_24_PADDED:
    case StrTimeSpecifier::HOUR_24_DECIMAL:
      return planner.AddDigits(civil::kHour);
    case StrTimeSpecifier::MINUTE_PADDED:
    case StrTimeSpecifier::MINUTE_DECIMAL:
      return planner.AddDigits(civil::kMinute);
    case StrTimeSpecifier::SECOND_PADDED:
    case StrTimeSpecifier::SECOND_DECIMAL:
      return planner.AddDigits(civil::kSecond);
    case StrTimeSpecifier::AM_PM:
      return planner.AddMeridiem(false);
    case StrTimeSpecifier::MICROSECOND_PADDED:
    case StrTimeSpecifier::MILLISECOND_PADDED:
      return planner.AddDigits({civil::Word::kFraction, 0, fraction_digits});
    default:
      return false;
  }
}

// A fraction takes all the digits it can, so before another digit it is never
// shorter than its width.
bool StrpTimeFormat::FractionBeforeDigit() const {
  for (idx_t i = 0; i < specifiers.size(); i++) {
    if (specifiers[i] != StrTimeSpecifier::MICROSECOND_PADDED &&
        specifiers[i] != StrTimeSpecifier::MILLISECOND_PADDED) {
      continue;
    }
    const auto& text = literals[i + 1];
    if (text.empty() ? i + 1 < specifiers.size() && numeric_width[i + 1] > 0
                     : absl::ascii_isdigit(text.front())) {
      return true;
    }
  }
  return false;
}

void StrpTimeFormat::Finish() {
  plans = civil::PlansBySize();
  const auto starts_with = [&](const DateSpecial& special) {
    idx_t pos = 0;
    return Date::TryConvertDateSpecial(literals[0].data(), literals[0].size(),
                                       pos, special);
  };
  const bool half_day = HasFormatSpecifier(StrTimeSpecifier::HOUR_12_PADDED) ||
                        HasFormatSpecifier(StrTimeSpecifier::HOUR_12_DECIMAL);
  if (half_day != HasFormatSpecifier(StrTimeSpecifier::AM_PM) ||
      (!literals[0].empty() && absl::ascii_isspace(literals[0].front())) ||
      starts_with(Date::PINF) || starts_with(Date::NINF) ||
      starts_with(Date::EPOCH)) {
    return;
  }
  const uint8_t most_digits =
    HasFormatSpecifier(StrTimeSpecifier::MICROSECOND_PADDED)   ? 6
    : HasFormatSpecifier(StrTimeSpecifier::MILLISECOND_PADDED) ? 3
                                                               : 1;
  const uint8_t least_digits = FractionBeforeDigit() ? most_digits : 1;
  civil::PlansBySize by_size;
  for (uint8_t digits = least_digits; digits <= most_digits; digits++) {
    civil::ReadPlanner planner{{
      .first_of_1900s = FIRST_YEAR_OF_1900S,
      .missing_is_1900 = true,
    }};
    for (idx_t i = 0; i < literals.size(); i++) {
      if (!absl::c_all_of(literals[i],
                          [&](char c) { return planner.AddText(c); }) ||
          (i < specifiers.size() &&
           !PlanSpecifier(planner, specifiers[i], digits))) {
        return;
      }
    }
    by_size.Add(planner);
  }
  plans = std::move(by_size);
}

enum class TimeSpecifierAMOrPM : uint8_t {
  TIME_SPECIFIER_NONE = 0,
  TIME_SPECIFIER_AM = 1,
  TIME_SPECIFIER_PM = 2,
};

int32_t StrpTimeFormat::TryParseCollection(const char* data, idx_t& pos,
                                           idx_t size,
                                           const string_t collection[],
                                           idx_t collection_count) const {
  for (idx_t c = 0; c < collection_count; c++) {
    auto& entry = collection[c];
    auto entry_data = entry.GetData();
    auto entry_size = entry.GetSize();
    // check if this entry matches
    if (pos + entry_size > size) {
      // too big: can't match
      continue;
    }
    // compare the characters
    idx_t i;
    for (i = 0; i < entry_size; i++) {
      if (absl::ascii_tolower(entry_data[i]) !=
          absl::ascii_tolower(data[pos + i])) {
        break;
      }
    }
    if (i == entry_size) {
      // full match
      pos += entry_size;
      return UnsafeNumericCast<int32_t>(c);
    }
  }
  return -1;
}

namespace {

bool TryParseOffset(const char* data, idx_t& pos, idx_t size, int32_t& offset) {
  idx_t at = pos;
  if (at >= size || (data[at] != '+' && data[at] != '-')) {
    return false;
  }
  const int sign = data[at++] == '-' ? -1 : 1;
  const auto starts_pair = [&] {
    return at + 2 <= size && absl::ascii_isdigit(data[at]);
  };
  const auto read_pair = [&](int32_t& value) {
    if (!absl::ascii_isdigit(data[at + 1])) {
      return false;
    }
    value = (data[at] - '0') * 10 + (data[at + 1] - '0');
    at += 2;
    return true;
  };
  int32_t hours;
  int32_t minutes = 0;
  int32_t seconds = 0;
  if (!starts_pair() || !read_pair(hours)) {
    return false;
  }
  // optional minute specifier: expected either "MM" or ":MM"
  const bool colons_used = at < size && data[at] == ':';
  at += colons_used;
  if (starts_pair()) {
    if (!read_pair(minutes)) {
      return false;
    }
    // optional seconds specifier: must be ":SS"
    if (colons_used && at < size && data[at] == ':') {
      at++;
      if (!starts_pair()) {
        pos = at;
        return false;
      }
      if (!read_pair(seconds)) {
        return false;
      }
    }
  } else if (colons_used) {
    pos = at;
    return false;
  }
  offset = sign * ((hours * Interval::MINS_PER_HOUR + minutes) *
                     Interval::SECS_PER_MINUTE +
                   seconds);
  pos = at;
  return true;
}

}  // namespace

static constexpr std::string_view INVALID_HALF_DAY_HOUR =
  " AM/PM, expected an hour within the range [0..12]";

bool StrpTimeFormat::Parse(const char* data, size_t size, ParseResult& result,
                           bool strict) const {
  auto& result_data = result.data;
  auto& error_message = result.error_message;
  auto& error_position = result.error_position;

  // initialize the result
  result_data[0] = 1900;
  result_data[1] = 1;
  result_data[2] = 1;
  result_data[3] = 0;
  result_data[4] = 0;
  result_data[5] = 0;
  result_data[6] = 0;
  result_data[7] = 0;
  result.tz.clear();
  result.expected = {};
  // skip leading spaces
  while (size > 0 && absl::ascii_isspace(*data)) {
    data++;
    size--;
  }
  // Check for specials
  // Precheck for alphas for performance.
  idx_t pos = 0;
  result.is_special = false;
  if (size > 4) {
    if (absl::ascii_isalpha(*data)) {
      if (Date::TryConvertDateSpecial(data, size, pos, Date::PINF)) {
        result.is_special = true;
        result.special = date_t::infinity();
      } else if (Date::TryConvertDateSpecial(data, size, pos, Date::EPOCH)) {
        result.is_special = true;
        result.special = date_t::epoch();
      }
    } else if (*data == '-' &&
               Date::TryConvertDateSpecial(data, size, pos, Date::NINF)) {
      result.is_special = true;
      result.special = date_t::ninfinity();
    }
  }
  if (result.is_special) {
    // skip trailing spaces
    while (pos < size && absl::ascii_isspace(data[pos])) {
      pos++;
    }
    if (pos != size) {
      error_message = "Special timestamp did not match: trailing characters";
      error_position = pos;
      return false;
    }
    return true;
  }

  TimeSpecifierAMOrPM ampm = TimeSpecifierAMOrPM::TIME_SPECIFIER_NONE;

  // Year offset state (Year+W/j)
  auto offset_specifier = StrTimeSpecifier::WEEKDAY_DECIMAL;
  uint64_t weekno = 0;
  uint64_t weekday = 0;
  uint64_t yearday = 0;
  bool has_weekday = false;

  // ISO state (%G/%V/%u)
  // Out of range values to detect multiple specifications
  uint64_t iso_year = 10000;
  uint64_t iso_week = 54;
  uint64_t iso_weekday = 8;

  for (idx_t i = 0;; i++) {
    D_ASSERT(i < literals.size());
    // first compare the literal
    const auto& literal = literals[i];
    for (size_t l = 0; l < literal.size();) {
      // Match runs of spaces to runs of spaces.
      if (absl::ascii_isspace(literal[l])) {
        if (pos >= size || !absl::ascii_isspace(data[pos])) {
          error_message = "Space does not match, expected ";
          result.expected = literal;
          error_position = pos;
          return false;
        }
        for (++pos; pos < size && absl::ascii_isspace(data[pos]); ++pos) {
        }
        for (++l; l < literal.size() && absl::ascii_isspace(literal[l]); ++l) {
        }
        continue;
      }
      // literal does not match
      if (pos >= size || data[pos] != literal[l]) {
        error_message = "Literal does not match, expected ";
        result.expected = literal;
        error_position = pos;
        return false;
      }
      pos++;
      l++;
    }
    if (i == specifiers.size()) {
      break;
    }
    // now parse the specifier
    if (numeric_width[i] > 0) {
      // numeric specifier: parse a number
      uint64_t number = 0;
      int digits = 0;
      size_t start_pos = pos;
      size_t end_pos = start_pos + UnsafeNumericCast<size_t>(numeric_width[i]);
      while (pos < size && pos < end_pos && absl::ascii_isdigit(data[pos])) {
        number = number * 10 + UnsafeNumericCast<uint64_t>(data[pos]) - '0';
        pos++;
        ++digits;
      }
      if (pos == start_pos) {
        // expected a number here
        error_message = "Expected a number";
        error_position = start_pos;
        return false;
      }
      switch (specifiers[i]) {
        case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
        case StrTimeSpecifier::DAY_OF_MONTH:
          if (number < 1 || number > 31) {
            error_message =
              "Day out of range, expected a value between 1 and 31";
            error_position = start_pos;
            return false;
          }
          // day of the month
          result_data[2] = UnsafeNumericCast<int32_t>(number);
          offset_specifier = specifiers[i];
          break;
        case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
        case StrTimeSpecifier::MONTH_DECIMAL:
          if (number < 1 || number > 12) {
            error_message =
              "Month out of range, expected a value between 1 and 12";
            error_position = start_pos;
            return false;
          }
          // month number
          result_data[1] = UnsafeNumericCast<int32_t>(number);
          offset_specifier = specifiers[i];
          break;
        case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
        case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
          switch (offset_specifier) {
            case StrTimeSpecifier::YEAR_ISO:
            case StrTimeSpecifier::WEEK_NUMBER_ISO:
              // Override
            case StrTimeSpecifier::WEEKDAY_DECIMAL:
              // First offset specifier
              offset_specifier = specifiers[i];
              break;
            default:
              break;
          }
          // year without century..
          // Python uses 69 as a crossover point (i.e. >= 69 is 19.., < 69
          // is 20..)
          if (pos - start_pos < 2 && strict) {
            return false;
          }
          if (number >= 100) {
            // %y only supports numbers between [0..99]
            error_message =
              "Year without century out of range, expected a value between 0 "
              "and 99";
            error_position = start_pos;
            return false;
          }
          if (number >= FIRST_YEAR_OF_1900S) {
            result_data[0] = int32_t(1900 + number);
          } else {
            result_data[0] = int32_t(2000 + number);
          }
          break;
        case StrTimeSpecifier::YEAR_DECIMAL:
          switch (offset_specifier) {
            case StrTimeSpecifier::YEAR_ISO:
            case StrTimeSpecifier::WEEK_NUMBER_ISO:
              // Override
            case StrTimeSpecifier::WEEKDAY_DECIMAL:
              // First offset specifier
              offset_specifier = specifiers[i];
              break;
            default:
              break;
          }
          if (pos - start_pos < 2 && strict) {
            return false;
          }
          // year as full number
          result_data[0] = UnsafeNumericCast<int32_t>(number);
          break;
        case StrTimeSpecifier::YEAR_ISO:
          switch (offset_specifier) {
            // y/m/d overrides G/V/u but does not conflict
            case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
            case StrTimeSpecifier::DAY_OF_MONTH:
            case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
            case StrTimeSpecifier::MONTH_DECIMAL:
            case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
            case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
            case StrTimeSpecifier::YEAR_DECIMAL:
              // Just validate, don't use
              break;
            case StrTimeSpecifier::WEEKDAY_DECIMAL:
              // First offset specifier
              offset_specifier = specifiers[i];
              break;
            case StrTimeSpecifier::YEAR_ISO:
            case StrTimeSpecifier::WEEK_NUMBER_ISO:
              // Already parsing ISO
              if (iso_year <= 9999) {
                error_message = "Multiple ISO year offsets specified";
                error_position = start_pos;
                return false;
              }
              break;
            default:
              error_message = "Incompatible ISO year offset specified";
              error_position = start_pos;
              return false;
          }
          if (number > 9999) {
            // %G only supports numbers between [0..9999]
            error_message =
              "ISO Year out of range, expected a value between 0000 and 9999";
            error_position = start_pos;
            return false;
          }
          iso_year = number;
          break;
        case StrTimeSpecifier::HOUR_24_PADDED:
        case StrTimeSpecifier::HOUR_24_DECIMAL:
          if (number >= 24) {
            error_message =
              "Hour out of range, expected a value between 0 and 23";
            error_position = start_pos;
            return false;
          }
          // hour as full number
          result_data[3] = UnsafeNumericCast<int32_t>(number);
          break;
        case StrTimeSpecifier::HOUR_12_PADDED:
        case StrTimeSpecifier::HOUR_12_DECIMAL:
          if (number < 1 || number > 12) {
            error_message =
              "Hour12 out of range, expected a value between 1 and 12";
            error_position = start_pos;
            return false;
          }
          // 12-hour number: start off by just storing the number
          result_data[3] = UnsafeNumericCast<int32_t>(number);
          break;
        case StrTimeSpecifier::MINUTE_PADDED:
        case StrTimeSpecifier::MINUTE_DECIMAL:
          if (number >= 60) {
            error_message =
              "Minutes out of range, expected a value between 0 and 59";
            error_position = start_pos;
            return false;
          }
          // minutes
          result_data[4] = UnsafeNumericCast<int32_t>(number);
          break;
        case StrTimeSpecifier::SECOND_PADDED:
        case StrTimeSpecifier::SECOND_DECIMAL:
          if (number >= 60) {
            error_message =
              "Seconds out of range, expected a value between 0 and 59";
            error_position = start_pos;
            return false;
          }
          // seconds
          result_data[5] = UnsafeNumericCast<int32_t>(number);
          break;
        case StrTimeSpecifier::NANOSECOND_PADDED:
          for (; digits < numeric_width[i]; ++digits) {
            number *= 10;
          }
          D_ASSERT(
            number <
            Interval::NANOS_PER_SEC);  // enforced by the length of the number
          // nanoseconds
          result_data[6] = UnsafeNumericCast<int32_t>(number);
          break;
        case StrTimeSpecifier::MICROSECOND_PADDED:
          for (; digits < numeric_width[i]; ++digits) {
            number *= 10;
          }
          D_ASSERT(
            number <
            Interval::MICROS_PER_SEC);  // enforced by the length of the number
          // nanoseconds
          result_data[6] =
            UnsafeNumericCast<int32_t>(number * Interval::NANOS_PER_MICRO);
          break;
        case StrTimeSpecifier::MILLISECOND_PADDED:
          for (; digits < numeric_width[i]; ++digits) {
            number *= 10;
          }
          D_ASSERT(
            number <
            Interval::MSECS_PER_SEC);  // enforced by the length of the number
          // nanoseconds
          result_data[6] =
            UnsafeNumericCast<int32_t>(number * Interval::NANOS_PER_MSEC);
          break;
        case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
        case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST:
          // m/d overrides WU/w but does not conflict
          switch (offset_specifier) {
            case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
            case StrTimeSpecifier::DAY_OF_MONTH:
            case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
            case StrTimeSpecifier::MONTH_DECIMAL:
              // Just validate, don't use
              break;
            case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
            case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
            case StrTimeSpecifier::YEAR_DECIMAL:
              // Switch to offset parsing
            case StrTimeSpecifier::WEEKDAY_DECIMAL:
              // First offset specifier
              offset_specifier = specifiers[i];
              break;
            default:
              error_message = "Multiple week offsets specified";
              error_position = start_pos;
              return false;
          }
          if (number > 53) {
            error_message =
              "Week out of range, expected a value between 0 and 53";
            error_position = start_pos;
            return false;
          }
          weekno = number;
          break;
        case StrTimeSpecifier::WEEKDAY_DECIMAL:
          if (number > 6) {
            error_message =
              "Weekday out of range, expected a value between 0 and 6";
            error_position = start_pos;
            return false;
          }
          has_weekday = true;
          weekday = number;
          break;
        case StrTimeSpecifier::WEEK_NUMBER_ISO:
          switch (offset_specifier) {
            case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
            case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
            case StrTimeSpecifier::YEAR_DECIMAL:
              error_message =
                "ISO week offsets are incompatible with non-ISO year "
                "specifiers. Use '%G' instead";
              error_position = start_pos;
              return false;
            case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
            case StrTimeSpecifier::DAY_OF_MONTH:
            case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
            case StrTimeSpecifier::MONTH_DECIMAL:
              // Just validate, don't use
              break;
            case StrTimeSpecifier::WEEKDAY_DECIMAL:
              // First offset specifier
              offset_specifier = specifiers[i];
              break;
            case StrTimeSpecifier::WEEK_NUMBER_ISO:
            case StrTimeSpecifier::YEAR_ISO:
              // Already parsing ISO
              if (iso_week <= 53) {
                error_message = "Multiple ISO week offsets specified";
                error_position = start_pos;
                return false;
              }
              break;
            default:
              error_message = "Incompatible ISO week offset specified";
              error_position = start_pos;
              return false;
          }
          if (number < 1 || number > 53) {
            error_message =
              "ISO week offset out of range, expected a value between 1 and 53";
            error_position = start_pos;
            return false;
          }
          iso_week = number;
          break;
        case StrTimeSpecifier::WEEKDAY_ISO:
          if (iso_weekday <= 7) {
            error_message = "Multiple ISO weekday offsets specified";
            error_position = start_pos;
            return false;
          }
          if (number < 1 || number > 7) {
            error_message =
              "ISO weekday offset out of range, expected a value between 1 and "
              "7";
            error_position = start_pos;
            return false;
          }
          iso_weekday = number;
          break;
        case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
        case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL:
          // m/d overrides j but does not conflict
          switch (offset_specifier) {
            case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
            case StrTimeSpecifier::DAY_OF_MONTH:
            case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
            case StrTimeSpecifier::MONTH_DECIMAL:
              // Just validate, don't use
              break;
            case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
            case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
            case StrTimeSpecifier::YEAR_DECIMAL:
              // Switch to offset parsing
            case StrTimeSpecifier::WEEKDAY_DECIMAL:
              // First offset specifier
              offset_specifier = specifiers[i];
              break;
            default:
              error_message = "Multiple year offsets specified";
              error_position = start_pos;
              return false;
          }
          if (number < 1 || number > 366) {
            error_message =
              "Year day out of range, expected a value between 1 and 366";
            error_position = start_pos;
            return false;
          }
          yearday = number;
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Unsupported specifier for strptime"));
      }
    } else {
      switch (specifiers[i]) {
        case StrTimeSpecifier::AM_PM: {
          // parse the next 2 characters
          if (pos + 2 > size) {
            // no characters left to parse
            error_message = "Expected AM/PM";
            error_position = pos;
            return false;
          }
          char pa_char = absl::ascii_tolower(data[pos]);
          char m_char = absl::ascii_tolower(data[pos + 1]);
          if (m_char != 'm') {
            error_message = "Expected AM/PM";
            error_position = pos;
            return false;
          }
          if (pa_char == 'p') {
            ampm = TimeSpecifierAMOrPM::TIME_SPECIFIER_PM;
          } else if (pa_char == 'a') {
            ampm = TimeSpecifierAMOrPM::TIME_SPECIFIER_AM;
          } else {
            error_message = "Expected AM/PM";
            error_position = pos;
            return false;
          }
          pos += 2;
          break;
        }
        // we parse weekday names, but we don't use them as information
        case StrTimeSpecifier::ABBREVIATED_WEEKDAY_NAME:
          if (TryParseCollection(data, pos, size, Date::DAY_NAMES_ABBREVIATED,
                                 7) < 0) {
            error_message =
              "Expected an abbreviated day name (Mon, Tue, Wed, Thu, Fri, Sat, "
              "Sun)";
            error_position = pos;
            return false;
          }
          break;
        case StrTimeSpecifier::FULL_WEEKDAY_NAME:
          if (TryParseCollection(data, pos, size, Date::DAY_NAMES, 7) < 0) {
            error_message =
              "Expected a full day name (Monday, Tuesday, etc...)";
            error_position = pos;
            return false;
          }
          break;
        case StrTimeSpecifier::ABBREVIATED_MONTH_NAME: {
          int32_t month = TryParseCollection(data, pos, size,
                                             Date::MONTH_NAMES_ABBREVIATED, 12);
          if (month < 0) {
            error_message =
              "Expected an abbreviated month name (Jan, Feb, Mar, etc..)";
            error_position = pos;
            return false;
          }
          result_data[1] = month + 1;
          break;
        }
        case StrTimeSpecifier::FULL_MONTH_NAME: {
          int32_t month =
            TryParseCollection(data, pos, size, Date::MONTH_NAMES, 12);
          if (month < 0) {
            error_message =
              "Expected a full month name (January, February, etc...)";
            error_position = pos;
            return false;
          }
          result_data[1] = month + 1;
          break;
        }
        case StrTimeSpecifier::UTC_OFFSET:
          if (!TryParseOffset(data, pos, size, result_data[7])) {
            error_message = "Expected ±HH[MM] or -HH[:MM[:SS]]";
            error_position = pos;
            return false;
          }
          break;
        case StrTimeSpecifier::TZ_NAME: {
          // skip leading spaces
          while (pos < size && absl::ascii_isspace(data[pos])) {
            pos++;
          }
          const auto tz_begin = data + pos;
          // stop when we encounter a non-tz character
          while (pos < size && Timestamp::CharacterIsTimeZone(data[pos])) {
            pos++;
          }
          const auto tz_end = data + pos;
          // Can't fully validate without a list - caller's responsibility.
          // But tz must not be empty.
          if (tz_end == tz_begin) {
            error_message = "Empty Time Zone name";
            error_position = UnsafeNumericCast<idx_t>(tz_begin - data);
            return false;
          }
          result.tz.assign(tz_begin, tz_end);
          if (result.tz.find_first_of("+-") == 3 &&
              (absl::StartsWithIgnoreCase(result.tz, "GMT") ||
               absl::StartsWithIgnoreCase(result.tz, "UTC"))) {
            // GMT+0300, as JavaScript prints it, is east of Greenwich
            result.tz[3] = result.tz[3] == '+' ? '-' : '+';
          }
          break;
        }
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Unsupported specifier for strptime"));
      }
    }
  }
  // skip trailing spaces
  while (pos < size && absl::ascii_isspace(data[pos])) {
    pos++;
  }
  if (pos != size) {
    error_message = "Full specifier did not match: trailing characters";
    error_position = pos;
    return false;
  }
  if (ampm != TimeSpecifierAMOrPM::TIME_SPECIFIER_NONE) {
    if (result_data[3] > 12) {
      error_message = INVALID_HALF_DAY_HOUR;
      return false;
    }
    // adjust the hours based on the AM or PM specifier
    if (ampm == TimeSpecifierAMOrPM::TIME_SPECIFIER_AM) {
      // AM: 12AM=0, 1AM=1, 2AM=2, ..., 11AM=11
      if (result_data[3] == 12) {
        result_data[3] = 0;
      }
    } else {
      // PM: 12PM=12, 1PM=13, 2PM=14, ..., 11PM=23
      if (result_data[3] != 12) {
        result_data[3] += 12;
      }
    }
  }
  switch (offset_specifier) {
    case StrTimeSpecifier::YEAR_ISO:
    case StrTimeSpecifier::WEEK_NUMBER_ISO: {
      // Default to 1900-01-01
      iso_year = (iso_year > 9999) ? 1900 : iso_year;
      iso_week = (iso_week > 53) ? 1 : iso_week;
      iso_weekday = (iso_weekday > 7) ? 1 : iso_weekday;
      // Gregorian and ISO agree on the year of January 4
      auto jan4 = Date::FromDate(UnsafeNumericCast<int32_t>(iso_year), 1, 4);
      // ISO Week 1 starts on the previous Monday
      auto week1 = Date::GetMondayOfCurrentWeek(jan4);
      // ISO Week N starts N-1 weeks later
      auto iso_date = week1 + UnsafeNumericCast<int32_t>((iso_week - 1) * 7 +
                                                         (iso_weekday - 1));
      Date::Convert(iso_date, result_data[0], result_data[1], result_data[2]);
      break;
    }
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
    case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST: {
      // Adjust weekday to be 0-based for the week type
      if (has_weekday) {
        weekday = (weekday + 7 -
                   static_cast<uint64_t>(
                     offset_specifier ==
                     StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST)) %
                  7;
      }
      // Get the start of week 1, move back 7 days and then weekno * 7 + weekday
      // gives the date
      const auto jan1 = Date::FromDate(result_data[0], 1, 1);
      auto yeardate = Date::GetMondayOfCurrentWeek(jan1);
      yeardate -=
        int(offset_specifier == StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST);
      // Is there a week 0?
      yeardate -= 7 * int(yeardate >= jan1);
      yeardate += UnsafeNumericCast<int32_t>(weekno * 7 + weekday);
      Date::Convert(yeardate, result_data[0], result_data[1], result_data[2]);
      break;
    }
    case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
    case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL: {
      auto yeardate = Date::FromDate(result_data[0], 1, 1);
      yeardate += UnsafeNumericCast<int32_t>(yearday - 1);
      Date::Convert(yeardate, result_data[0], result_data[1], result_data[2]);
      break;
    }
    case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
    case StrTimeSpecifier::DAY_OF_MONTH:
    case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
    case StrTimeSpecifier::MONTH_DECIMAL:
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
    case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
    case StrTimeSpecifier::YEAR_DECIMAL:
      // m/d overrides UWVwu/j
      break;
    default:
      D_ASSERT(offset_specifier == StrTimeSpecifier::WEEKDAY_DECIMAL);
      break;
  }

  return true;
}

//! Parses a timestamp using the given specifier
bool StrpTimeFormat::Parse(string_t str, ParseResult& result,
                           bool strict) const {
  auto data = str.GetData();
  idx_t size = str.GetSize();
  return Parse(data, size, result, strict);
}

std::string StrpTimeFormat::FormatStrpTimeError(std::string_view input,
                                                optional_idx position) {
  if (!position.IsValid()) {
    return std::string();
  }
  return absl::StrCat(input, "\n", std::string(position.GetIndex(), ' '), "^");
}

date_t StrpTimeFormat::ParseResult::ToDate() {
  if (is_special) {
    return special;
  }
  return Date::FromDate(data[0], data[1], data[2]);
}

bool StrpTimeFormat::ParseResult::TryTo(date_t& result) {
  if (is_special) {
    result = special;
    return true;
  }
  return Date::TryFromDate(data[0], data[1], data[2], result);
}

int32_t StrpTimeFormat::ParseResult::GetMicros() const {
  return UnsafeNumericCast<int32_t>((data[6] + Interval::NANOS_PER_MICRO / 2) /
                                    Interval::NANOS_PER_MICRO);
}

dtime_t StrpTimeFormat::ParseResult::ToTime() {
  return Time::FromTime(data[3], data[4], data[5] - data[7], GetMicros());
}

int64_t StrpTimeFormat::ParseResult::ToTimeNS() {
  return Time::ToNanoTime(data[3], data[4], data[5] - data[7], data[6]);
}

timestamp_t StrpTimeFormat::ParseResult::ToTimestamp() {
  if (is_special) {
    return special.IsFinite() ? Timestamp::FromDatetime(special, dtime_t(0))
                              : Timestamp::FromInfinity(special);
  }

  date_t date = ToDate();
  dtime_t time = ToTime();
  return Timestamp::FromDatetime(date, time);
}

bool StrpTimeFormat::ParseResult::TryTo(timestamp_t& result) {
  if (is_special) {
    result = ToTimestamp();
    return true;
  }
  date_t date;
  if (!TryTo(date)) {
    return false;
  }
  dtime_t time = ToTime();
  return Timestamp::TryFromDatetime(date, time, result);
}

timestamp_ns_t StrpTimeFormat::ParseResult::ToTimestampNS() {
  timestamp_ns_t result;
  if (!TryTo(result)) [[unlikely]] {
    int64_t midnight;
    if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
          ToDate().days, Interval::NANOS_PER_DAY, midnight)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Date out of nanosecond range: ", data[0], "-",
                              data[1], "-", data[2]));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
      ERR_MSG("Overflow exception in date/time -> timestamp_ns conversion"));
  }
  return result;
}

bool StrpTimeFormat::ParseResult::TryTo(timestamp_ns_t& result) {
  if (is_special) {
    result.value = special.IsFinite() ? special.days * Interval::NANOS_PER_DAY
                                      : Timestamp::FromInfinity(special).value;
    return true;
  }
  date_t date;
  if (!TryTo(date)) {
    return false;
  }

  // Don't use rounded µs
  const auto value = __int128{date.days} * Interval::NANOS_PER_DAY + ToTimeNS();
  result.value = static_cast<int64_t>(value);
  return result.value == value && result.IsFinite();
}

std::string StrpTimeFormat::ParseResult::FormatError(
  std::string_view input, std::string_view format_specifier) const {
  const bool invalid_hour = error_message == INVALID_HALF_DAY_HOUR;
  return absl::StrCat(
    "Could not parse string \"", input, "\" according to format specifier \"",
    format_specifier, "\"\n", FormatStrpTimeError(input, error_position),
    "\nError: ",
    invalid_hour ? absl::StrCat("Invalid hour: ", data[3]) : std::string(),
    error_message, expected);
}

template<typename T>
bool StrpTimeFormat::TryParseAs(std::string_view text, T& result,
                                std::string_view type,
                                std::string* error_message) const {
  if constexpr (requires { plans.Read(text, result); }) {
    if (plans.Read(text, result)) {
      return true;
    }
  }
  ParseResult parsed;
  const bool matches = Parse(text.data(), text.size(), parsed);
  if (matches && parsed.TryTo(result)) {
    return true;
  }
  if (error_message) {
    *error_message = matches
                       ? absl::StrCat("Could not convert string \"", text,
                                      "\" according to format specifier \"",
                                      format_specifier, "\" to a valid ", type)
                       : parsed.FormatError(text, format_specifier);
  }
  return false;
}

bool StrpTimeFormat::TryParse(std::string_view text, date_t& result,
                              std::string* error_message) const {
  return TryParseAs(text, result, "date", error_message);
}

bool StrpTimeFormat::TryParse(std::string_view text, timestamp_t& result,
                              std::string* error_message) const {
  return TryParseAs(text, result, "timestamp", error_message);
}

bool StrpTimeFormat::TryParse(std::string_view text, timestamp_ns_t& result,
                              std::string* error_message) const {
  return TryParseAs(text, result, "timestamp", error_message);
}

}  // namespace duckdb
