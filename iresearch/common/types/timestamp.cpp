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

#include "iresearch/common/types/timestamp.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <chrono>
#include <ctime>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/exception/conversion_exception.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/text_parse.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/types/civil_date.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/time_zone_names.hpp"
#include "iresearch/common/windows.hpp"

namespace duckdb {

static_assert(sizeof(timestamp_t) == sizeof(int64_t), "timestamp_t was padded");

std::atomic<TimeZoneNames::known_t> TimeZoneNames::known{nullptr};
std::atomic<TimeZoneNames::abbreviation_t> TimeZoneNames::abbreviations{
  nullptr};

static bool CanStartTimestampSuffix(char c, bool zone_names) {
  return c == 'Z' || c == '+' || c == '-' || absl::ascii_isspace(c) ||
         (zone_names && absl::ascii_isalpha(c));
}

static bool DateTookEra(const char* str, idx_t pos) {
  bool bc = false;
  return pos >= 3 &&
         (str[pos - 1] == ')' || (absl::ascii_isspace(str[pos - 3]) &&
                                  Date::TryParseEra(str + pos - 2, 2, bc)));
}

static bool TryConvertUsualForm(const char* str, idx_t len, timestamp_t& result,
                                bool use_offset, bool& has_offset) {
  static constexpr idx_t SECONDS_END = 19;
  idx_t end = SECONDS_END;
  if (end < len && str[end] == '.') {
    do {
      end++;
    } while (end < len && absl::ascii_isdigit(str[end]));
  }
  if (len < end ||
      (len > end && str[end] != 'Z' && str[end] != '+' && str[end] != '-')) {
    return false;
  }
  if (!FastTimestamp(str, end, result)) {
    return false;
  }
  if (end == len) {
    return true;
  }
  int hh = 0;
  int mm = 0;
  int ss = 0;
  if (str[end] == 'Z') {
    end++;
  } else if (!Timestamp::TryParseUTCOffset(str, end, len, hh, mm, ss, false)) {
    return false;
  }
  if (end != len) {
    return false;
  }
  has_offset = true;
  if (use_offset) {
    result.value -= hh * Interval::MICROS_PER_HOUR +
                    mm * Interval::MICROS_PER_MINUTE +
                    ss * Interval::MICROS_PER_SEC;
  }
  return true;
}

// timestamp/datetime uses 64 bits, high 32 bits for date and low 32 bits for
// time string format is YYYY-MM-DDThh:mm:ssZ T may be a space Z is optional ISO
// 8601

TimestampCastResult Timestamp::TryConvertTimestampTZ(
  const char* str, idx_t len, timestamp_t& result, bool use_offset,
  bool& has_offset, string_t& tz, optional_ptr<int32_t> nanos, bool strict,
  optional_ptr<bool> month_range, optional_ptr<dtime_t> time_of_day) {
  idx_t pos;
  date_t date;
  dtime_t time;
  has_offset = false;
  if (nanos) {
    *nanos = 0;
  }
  if (time_of_day) {
    *time_of_day = dtime_t(0);
  } else if (TryConvertUsualForm(str, len, result, use_offset, has_offset)) {
    return TimestampCastResult::SUCCESS;
  }
  bool bc = false;
  const bool cut_era = Date::TryCutEra(str, len, bc);
  bool special = false;
  switch (Date::TryConvertDate(str, len, pos, date, special, false, strict,
                               month_range, bc)) {
    case DateCastResult::ERROR_INCORRECT_FORMAT:
      return TimestampCastResult::ERROR_INCORRECT_FORMAT;
    case DateCastResult::ERROR_RANGE:
      return TimestampCastResult::ERROR_RANGE;
    default:
      break;
  }
  if (cut_era && DateTookEra(str, pos)) {
    return TimestampCastResult::ERROR_INCORRECT_FORMAT;
  }
  has_offset = special;
  if (pos == len) {
    // no time: only a date or special
    if (date == date_t::infinity()) {
      result = timestamp_t::infinity();
      return TimestampCastResult::SUCCESS;
    } else if (date == date_t::ninfinity()) {
      result = timestamp_t::ninfinity();
      return TimestampCastResult::SUCCESS;
    }
    return Timestamp::TryFromDatetime(date, dtime_t(0), result)
             ? TimestampCastResult::SUCCESS
             : TimestampCastResult::ERROR_RANGE;
  }
  // try to parse a time field
  if (str[pos] == ' ' || str[pos] == 'T') {
    pos++;
  }
  const auto zone_check = TimeZoneNames::Check();
  auto time_len = Time::FieldsEnd(str + pos, len - pos);
  if (time_len == 0 && pos < len &&
      (str[pos] == '+' || str[pos] == '-' ||
       (zone_check && absl::ascii_isalpha(str[pos])))) {
    time = dtime_t(0);
  } else {
    idx_t time_pos = 0;
    // TryConvertTime may recursively call us, so we use TryConvertInterval.
    // Note that we can't pass strict== true here because we want to process any
    // suffix.
    if (!Time::TryConvertInterval(str + pos, time_len, time_pos, time, false,
                                  nanos) ||
        time_pos != time_len) {
      return TimestampCastResult::ERROR_INCORRECT_FORMAT;
    }
    // We parsed an interval, so make sure it is in range.
    if (time.value > Interval::MICROS_PER_DAY) {
      return TimestampCastResult::ERROR_RANGE;
    }
    pos += time_pos;
    if (!Time::TryParseMeridiem(str, len, pos, time)) {
      return TimestampCastResult::ERROR_RANGE;
    }
    if (pos < len &&
        !CanStartTimestampSuffix(str[pos], zone_check != nullptr)) {
      return TimestampCastResult::ERROR_INCORRECT_FORMAT;
    }
  }
  if (!Timestamp::TryFromDatetime(date, time, result)) {
    return TimestampCastResult::ERROR_RANGE;
  }
  if (time_of_day) {
    *time_of_day = time;
  }
  if (pos < len) {
    int hh, mm, ss;
    auto zone_pos = pos;
    while (zone_pos < len && str[zone_pos] == ' ') {
      zone_pos++;
    }
    const bool spaced = zone_pos > pos;
    const bool sign =
      zone_pos < len && (str[zone_pos] == '+' || str[zone_pos] == '-');
    const bool name_after_z = zone_check && zone_pos + 1 < len &&
                              absl::ascii_isalpha(str[zone_pos + 1]);
    if (zone_pos < len && str[zone_pos] == 'Z' &&
        ((!spaced && !name_after_z) || zone_pos + 1 == len ||
         absl::ascii_isspace(str[zone_pos + 1]))) {
      // skip a "Z" at the end (as per the ISO8601 specs)
      pos = zone_pos + 1;
      has_offset = true;
    } else if ((!spaced || sign) && Timestamp::TryParseUTCOffset(
                                      str, zone_pos, len, hh, mm, ss, false)) {
      pos = zone_pos;
      const int64_t delta = hh * Interval::MICROS_PER_HOUR +
                            mm * Interval::MICROS_PER_MINUTE +
                            ss * Interval::MICROS_PER_SEC;
      if (use_offset &&
          !TrySubtractOperator::Operation(result.value, delta, result.value)) {
        return TimestampCastResult::ERROR_RANGE;
      }
      has_offset = true;
    } else if (sign) {
      return TimestampCastResult::ERROR_INCORRECT_FORMAT;
    } else {
      // Parse a time zone: / [A-Za-z0-9/_]+/
      if (zone_check) {
        pos = zone_pos;
      } else if (str[pos++] != ' ') {
        return TimestampCastResult::ERROR_NON_UTC_TIMEZONE;
      }
      auto tz_name = str + pos;
      for (; pos < len && CharacterIsTimeZone(str[pos]); ++pos) {
        continue;
      }
      auto tz_len = str + pos - tz_name;
      if (tz_len) {
        tz = string_t(tz_name, UnsafeNumericCast<uint32_t>(tz_len));
      }
      // Note that the caller must reinterpret the instant we return to the
      // given time zone
    }

    // skip any spaces at the end
    while (pos < len && absl::ascii_isspace(str[pos])) {
      pos++;
    }
    if (pos < len) {
      return TimestampCastResult::ERROR_INCORRECT_FORMAT;
    }
  }
  return TimestampCastResult::SUCCESS;
}

TimestampCastResult Timestamp::TryConvertTimestamp(
  const char* str, idx_t len, timestamp_t& result, bool use_offset,
  optional_ptr<int32_t> nanos, bool strict, optional_ptr<bool> month_range) {
  string_t tz(nullptr, 0);
  bool has_offset = false;
  auto success = TryConvertTimestampTZ(str, len, result, use_offset, has_offset,
                                       tz, nanos, strict, month_range);
  if (success != TimestampCastResult::SUCCESS) {
    return success;
  }
  if (tz.GetSize() == 0) {
    // no timezone provided - success!
    if (strict && has_offset && !Date::IsSpecialText(str, len)) {
      return TimestampCastResult::STRICT_UTC;
    }
    return TimestampCastResult::SUCCESS;
  }
  if (tz.GetSize() == 3) {
    // we can ONLY handle UTC without ICU being loaded
    auto tz_ptr = tz.GetData();
    if ((tz_ptr[0] == 'u' || tz_ptr[0] == 'U') &&
        (tz_ptr[1] == 't' || tz_ptr[1] == 'T') &&
        (tz_ptr[2] == 'c' || tz_ptr[2] == 'C')) {
      if (strict && has_offset) {
        return TimestampCastResult::STRICT_UTC;
      }
      return TimestampCastResult::SUCCESS;
    }
  }
  // We don't understand TZ without an extension, so fail if one was provided
  // AND we were supposed to use it.
  if (use_offset) {
    return TimestampCastResult::ERROR_NON_UTC_TIMEZONE;
  }
  const auto zone_check = TimeZoneNames::Check();
  if (zone_check && !zone_check(std::string_view(tz.GetData(), tz.GetSize()))) {
    return TimestampCastResult::ERROR_INCORRECT_FORMAT;
  }
  return strict ? TimestampCastResult::STRICT_UTC
                : TimestampCastResult::SUCCESS;
}

bool Timestamp::TryFromTimestampNanos(timestamp_t input, int32_t nanos,
                                      timestamp_ns_t& result) {
  if (!input.IsFinite()) {
    result.value = input.value;
    return true;
  }
  const auto value =
    hugeint_t(input.value) * hugeint_t(Interval::NANOS_PER_MICRO) +
    hugeint_t(nanos);
  return Hugeint::TryCast(value, result.value) && result.IsFinite();
}

TimestampCastResult Timestamp::TryConvertTimestamp(
  const char* str, idx_t len, timestamp_ns_t& result, bool use_offset,
  bool strict, optional_ptr<bool> month_range) {
  int32_t nanos = 0;
  timestamp_t micros;
  auto success = TryConvertTimestamp(str, len, micros, use_offset, &nanos,
                                     strict, month_range);
  if (success != TimestampCastResult::SUCCESS &&
      success != TimestampCastResult::STRICT_UTC) {
    return success;
  }
  if (!TryFromTimestampNanos(micros, nanos, result)) {
    return TimestampCastResult::ERROR_INCORRECT_FORMAT;
  }
  return success;
}

std::string Timestamp::FormatError(std::string_view str) {
  return absl::StrCat(
    "invalid timestamp field format: \"", str,
    "\", expected format is (YYYY-MM-DD HH:MM[:SS[.US]][±HH[:MM[:SS]]| ZONE])");
}

std::string Timestamp::UnsupportedTimezoneError(std::string_view str) {
  return absl::StrCat("timestamp field value \"", str,
                      "\" has a timestamp that is not UTC.\nUse the "
                      "TIMESTAMPTZ type with the ICU extension loaded "
                      "to handle non-UTC timestamps.");
}

std::string Timestamp::RangeError(std::string_view str) {
  return absl::StrCat("timestamp field value out of range: \"", str, "\"");
}

std::string Timestamp::FormatError(string_t str) {
  return Timestamp::FormatError(str.AsView());
}

std::string Timestamp::UnsupportedTimezoneError(string_t str) {
  return Timestamp::UnsupportedTimezoneError(str.AsView());
}

std::string Timestamp::RangeError(string_t str) {
  return Timestamp::RangeError(str.AsView());
}

timestamp_t Timestamp::FromCString(const char* str, idx_t len, bool use_offset,
                                   optional_ptr<int32_t> nanos) {
  timestamp_t result;
  switch (Timestamp::TryConvertTimestamp(str, len, result, use_offset, nanos)) {
    case TimestampCastResult::SUCCESS:
    case TimestampCastResult::STRICT_UTC:
      break;
    case TimestampCastResult::ERROR_NON_UTC_TIMEZONE:
      throw ConversionException(
        UnsupportedTimezoneError(std::string_view(str, len)));
    case TimestampCastResult::ERROR_INCORRECT_FORMAT:
      throw ConversionException(FormatError(std::string_view(str, len)));
    case TimestampCastResult::ERROR_RANGE:
      throw ConversionException(RangeError(std::string_view(str, len)));
  }
  return result;
}

static bool TryParsePostgresUTCOffset(const char* str, idx_t& pos, idx_t len,
                                      int& hh, int& mm, int& ss) {
  idx_t curpos = pos;
  if (curpos >= len || (str[curpos] != '+' && str[curpos] != '-')) {
    return false;
  }
  const int sign = str[curpos++] == '-' ? -1 : 1;
  const auto read_digits = [&](idx_t limit, int& value) {
    const auto start = curpos;
    value = 0;
    while (curpos < len && curpos - start < limit &&
           absl::ascii_isdigit(str[curpos])) {
      value = value * 10 + (str[curpos++] - '0');
    }
    return curpos - start;
  };
  int number;
  const auto digits = read_digits(4, number);
  if (digits == 0) {
    return false;
  }
  int hours = number;
  int minutes = 0;
  int seconds = 0;
  if (digits > 2) {
    hours = number / 100;
    minutes = number % 100;
  } else if (curpos < len && str[curpos] == ':') {
    curpos++;
    if (read_digits(2, minutes) == 0) {
      return false;
    }
    if (curpos < len && str[curpos] == ':') {
      curpos++;
      if (read_digits(2, seconds) == 0) {
        return false;
      }
    }
  }
  if (hours > 15 || minutes >= 60 || seconds >= 60) {
    return false;
  }
  hh = sign * hours;
  mm = sign * minutes;
  ss = sign * seconds;
  pos = curpos;
  return true;
}

bool Timestamp::TryParseUTCOffset(const char* str, idx_t& pos, idx_t len,
                                  int& hh, int& mm, int& ss, bool strict) {
  hh = 0;
  mm = 0;
  ss = 0;
  if (!strict) {
    return TryParsePostgresUTCOffset(str, pos, len, hh, mm, ss);
  }
  idx_t curpos = pos;
  // parse the next 3 characters
  if (curpos + 3 > len) {
    // no characters left to parse
    return false;
  }
  char sign_char = str[curpos];
  if (sign_char != '+' && sign_char != '-') {
    // expected either + or -
    return false;
  }
  curpos++;
  if (!absl::ascii_isdigit(str[curpos])) {
    // expected H
    return false;
  }
  hh = (str[curpos++] - '0');
  if (!absl::ascii_isdigit(str[curpos])) {
    // expected HH
    return false;
  }
  hh = hh * 10 + +(str[curpos++] - '0');
  if (sign_char == '-') {
    hh = -hh;
  }

  // optional minute specifier: expected either "MM" or ":MM"
  if (curpos >= len) {
    // done, nothing left
    pos = curpos;
    return true;
  }
  const bool colons_used = (str[curpos] == ':');
  if (colons_used) {
    curpos++;
  }
  if (curpos + 2 > len || !absl::ascii_isdigit(str[curpos])) {
    // no MM specifier
    pos = curpos;
    return colons_used ? false : true;
  }
  // we have an MM specifier: parse it
  mm = (str[curpos++] - '0');
  if (!absl::ascii_isdigit(str[curpos])) {
    // expected MM
    return false;
  }
  mm = mm * 10 + +(str[curpos++] - '0');
  if (sign_char == '-') {
    mm = -mm;
  }

  // optional seconds specifier: must be ":SS"
  if (curpos >= len || !colons_used || (str[curpos] != ':')) {
    // done, nothing left
    pos = curpos;
    return true;
  }
  // Skip colon and read seconds
  curpos++;
  if (curpos + 2 > len || !absl::ascii_isdigit(str[curpos])) {
    // no SS specifier
    pos = curpos;
    return colons_used ? false : true;
  }
  // we have an SS specifier: parse it
  ss = (str[curpos++] - '0');
  if (!absl::ascii_isdigit(str[curpos])) {
    // expected SS
    return false;
  }
  ss = ss * 10 + +(str[curpos++] - '0');
  if (sign_char == '-') {
    ss = -ss;
  }
  pos = curpos;

  return true;
}

timestamp_t Timestamp::FromString(const std::string& str, bool use_offset) {
  return Timestamp::FromCString(str.c_str(), str.size(), use_offset);
}

std::string Timestamp::ToString(timestamp_t timestamp) {
  char buffer[TimestampToStringCast::MAX_LENGTH];
  return std::string(buffer, TimestampToStringCast::Write(timestamp, buffer));
}

date_t Timestamp::GetDate(timestamp_t timestamp) {
  if (timestamp == timestamp_t::infinity()) [[unlikely]] {
    return date_t::infinity();
  }
  if (timestamp == timestamp_t::ninfinity()) [[unlikely]] {
    return date_t::ninfinity();
  }
  return date_t(UnsafeNumericCast<int32_t>(
    (timestamp.value + (timestamp.value < 0)) / Interval::MICROS_PER_DAY -
    (timestamp.value < 0)));
}

date_t Timestamp::GetDateNS(timestamp_ns_t timestamp) {
  if (timestamp == timestamp_ns_t::infinity()) [[unlikely]] {
    return date_t::infinity();
  }
  if (timestamp == timestamp_ns_t::ninfinity()) [[unlikely]] {
    return date_t::ninfinity();
  }
  return date_t(UnsafeNumericCast<int32_t>(
    (timestamp.value + (timestamp.value < 0)) / Interval::NANOS_PER_DAY -
    (timestamp.value < 0)));
}

[[noreturn, gnu::noinline]] void Timestamp::ThrowInfiniteTime(
  const char* type) {
  throw ConversionException("Can't get %s of infinite TIMESTAMP", type);
}

bool Timestamp::TryFromDatetime(date_t date, dtime_tz_t timetz,
                                timestamp_t& result) {
  if (!TryFromDatetime(date, timetz.time(), result)) {
    return false;
  }
  // Offset is in seconds
  const auto offset = int64_t(timetz.offset() * Interval::MICROS_PER_SEC);
  if (!TryAddOperator::Operation(result.value, -offset, result.value)) {
    return false;
  }
  return result.IsFinite();
}

[[noreturn, gnu::noinline]] void Timestamp::ThrowDatetimeRange() {
  throw ConversionException("Date and time not in timestamp range");
}

void Timestamp::Convert(timestamp_t timestamp, date_t& out_date,
                        dtime_t& out_time) {
  if (!timestamp.IsFinite()) [[unlikely]] {
    throw ConversionException("Date out of range in timestamp conversion");
  }
  int64_t days = 0;
  SplitCivilDays<CIVIL_MICROS_PER_DAY>(timestamp.value, days, out_time.value);
  out_date = date_t(static_cast<int32_t>(days));
}

void Timestamp::Convert(timestamp_ns_t input, date_t& out_date,
                        dtime_t& out_time, int32_t& out_nanos) {
  out_date = Timestamp::GetDateNS(input);
  auto time_nanos = Timestamp::GetTimeNs(input).value;
  out_time = dtime_t(time_nanos / Interval::NANOS_PER_MICRO);
  out_nanos =
    UnsafeNumericCast<int32_t>(time_nanos % Interval::NANOS_PER_MICRO);
}

timestamp_t Timestamp::GetCurrentTimestamp() {
  auto now = std::chrono::system_clock::now();
  auto epoch_micros = std::chrono::duration_cast<std::chrono::microseconds>(
                        now.time_since_epoch())
                        .count();
  return FromEpochMicroSeconds(epoch_micros);
}

[[noreturn, gnu::noinline]] void Timestamp::ThrowEpochRange(const char* unit) {
  throw ConversionException("Could not convert Timestamp(%s) to Timestamp(US)",
                            unit);
}

timestamp_t Timestamp::FromEpochMicroSeconds(int64_t micros) {
  return timestamp_t(micros);
}

timestamp_t Timestamp::FromEpochNanoSecondsPossiblyInfinite(int64_t ns) {
  if (ns == std::numeric_limits<int64_t>::max()) {
    return timestamp_t::infinity();
  }
  if (ns == -std::numeric_limits<int64_t>::max()) {
    return timestamp_t::ninfinity();
  }
  return timestamp_t(ns / Interval::NANOS_PER_MICRO);
}

int64_t Timestamp::GetEpochSeconds(timestamp_t timestamp) {
  D_ASSERT(timestamp.IsFinite());
  return timestamp.value / Interval::MICROS_PER_SEC;
}

int64_t Timestamp::GetEpochMs(timestamp_t timestamp) {
  D_ASSERT(timestamp.IsFinite());
  return timestamp.value / Interval::MICROS_PER_MSEC;
}

int64_t Timestamp::GetEpochMicroSeconds(timestamp_t timestamp) {
  return timestamp.value;
}

bool Timestamp::TryGetEpochNanoSeconds(timestamp_t timestamp, int64_t& result) {
  D_ASSERT(timestamp.IsFinite());
  if (!TryMultiplyOperator::Operation(timestamp.value,
                                      Interval::NANOS_PER_MICRO, result)) {
    return false;
  }
  return true;
}

int64_t Timestamp::GetEpochNanoSeconds(timestamp_ns_t timestamp) {
  D_ASSERT(timestamp.IsFinite());
  return timestamp.value;
}

double Timestamp::GetJulianDay(timestamp_t timestamp) {
  double result = double(Timestamp::GetTime(timestamp).value);
  result /= Interval::MICROS_PER_DAY;
  result += double(Date::ExtractJulianDay(Timestamp::GetDate(timestamp)));
  return result;
}

TimestampComponents Timestamp::GetComponents(timestamp_t timestamp) {
  date_t date;
  dtime_t time;

  Convert(timestamp, date, time);

  TimestampComponents result;
  Date::Convert(date, result.year, result.month, result.day);
  Time::Convert(time, result.hour, result.minute, result.second,
                result.microsecond);
  result.nanosecond = 0;
  return result;
}

}  // namespace duckdb
