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

#include <absl/strings/ascii.h>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/timestamp_base.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

enum class TimestampCastResult : uint8_t {
  SUCCESS,
  ERROR_INCORRECT_FORMAT,
  ERROR_NON_UTC_TIMEZONE,
  ERROR_RANGE,
  STRICT_UTC,
};

struct TimestampComponents {
  int32_t year;
  int32_t month;
  int32_t day;

  int32_t hour;
  int32_t minute;
  int32_t second;
  int32_t microsecond;
  int16_t nanosecond;
};

//! The static Timestamp class holds helper functions for the timestamp types.
class Timestamp {
 public:
  // min timestamp is 290308-12-22 (BC)
  static constexpr int32_t MIN_YEAR = -290308;
  static constexpr int32_t MIN_MONTH = 12;
  static constexpr int32_t MIN_DAY = 22;

 public:
  //! Convert a string where the offset can also be a time zone string: /
  //! [A_Za-z0-9/_]+/ If has_offset is true, then the result is an instant that
  //! was offset from UTC If the tz is not empty, the result is still an
  //! instant, but the parts can be extracted and applied to the TZ
  static TimestampCastResult TryConvertTimestampTZ(
    const char* str, idx_t len, timestamp_t& result, const bool use_offset,
    bool& has_offset, string_t& tz, optional_ptr<int32_t> nanos = nullptr,
    bool strict = false, optional_ptr<bool> month_range = nullptr,
    optional_ptr<dtime_t> time_of_day = nullptr);
  //! Strict Timestamp does not accept offsets.
  static TimestampCastResult TryConvertTimestamp(
    const char* str, idx_t len, timestamp_t& result, const bool use_offset,
    optional_ptr<int32_t> nanos = nullptr, bool strict = false,
    optional_ptr<bool> month_range = nullptr);
  //! Convert a date object to a string in the format "YYYY-MM-DD hh:mm:ss"
  static std::string ToString(timestamp_t timestamp);

  static date_t GetDate(timestamp_t timestamp) {
    if (!timestamp.IsFinite()) [[unlikely]] {
      return timestamp == timestamp_t::infinity() ? date_t::infinity()
                                                  : date_t::ninfinity();
    }
    return date_t(static_cast<int32_t>(
      (timestamp.value + (timestamp.value < 0)) / Interval::MICROS_PER_DAY -
      (timestamp.value < 0)));
  }

  static dtime_t GetTime(timestamp_t timestamp) {
    if (!timestamp.IsFinite()) {
      ThrowInfiniteTime("TIME");
    }
    int64_t micros = timestamp.value % Interval::MICROS_PER_DAY;
    if (micros < 0) {
      micros += Interval::MICROS_PER_DAY;
    }
    return dtime_t(micros);
  }
  static dtime_ns_t GetTimeNs(timestamp_ns_t timestamp) {
    if (!timestamp.IsFinite()) {
      ThrowInfiniteTime("TIME_NS");
    }
    int64_t nanos = timestamp.value % Interval::NANOS_PER_DAY;
    if (nanos < 0) {
      nanos += Interval::NANOS_PER_DAY;
    }
    return dtime_ns_t(nanos);
  }
  [[noreturn, gnu::noinline]] static void ThrowInfiniteTime(const char* type);
  [[noreturn, gnu::noinline]] static void ThrowOutOfRange();
  static constexpr timestamp_t FromInfinity(date_t date) {
    return date == date_t::infinity() ? timestamp_t::infinity()
                                      : timestamp_t::ninfinity();
  }
  //! Create a Timestamp object from a specified (date, time) combination
  static timestamp_t FromDatetime(date_t date, dtime_t time) {
    timestamp_t result;
    if (!TryFromDatetime(date, time, result)) {
      ThrowDatetimeRange();
    }
    return result;
  }
  static bool TryFromDatetime(date_t date, dtime_t time, timestamp_t& result) {
    return !__builtin_mul_overflow(int64_t(date.days), Interval::MICROS_PER_DAY,
                                   &result.value) &&
           !__builtin_add_overflow(result.value, time.value, &result.value) &&
           result.IsFinite();
  }
  static bool TryFromDatetime(date_t date, dtime_tz_t timetz,
                              timestamp_t& result);
  [[noreturn, gnu::noinline]] static void ThrowDatetimeRange();
  //! Scale up to ns
  static bool TryFromTimestampNanos(timestamp_t ts, int32_t nanos,
                                    timestamp_ns_t& result) {
    if (!ts.IsFinite()) {
      result.value = ts.value;
      return true;
    }
    const auto value = __int128{ts.value} * Interval::NANOS_PER_MICRO + nanos;
    result.value = static_cast<int64_t>(value);
    return result.value == value && result.IsFinite();
  }

  //! Is the character a valid part of a time zone name?
  static bool CharacterIsTimeZone(char c) {
    return absl::ascii_isalpha(c) || absl::ascii_isdigit(c) || c == '_' ||
           c == '/' || c == '+' || c == '-' || c == ':';
  }

  //! Extract the date and time from a given timestamp object
  static void Convert(timestamp_t date, date_t& out_date, dtime_t& out_time);
  //! Extract the date and time from a given timestamp object
  static void Convert(timestamp_ns_t date, date_t& out_date, dtime_t& out_time,
                      int32_t& out_nanos);
  //! Returns current timestamp
  static timestamp_t GetCurrentTimestamp();

  static bool TryFromEpochUnits(int64_t value, int64_t factor,
                                int64_t& result) {
    if (value == std::numeric_limits<int64_t>::max() ||
        value <= -std::numeric_limits<int64_t>::max()) {
      result = value == std::numeric_limits<int64_t>::max()
                 ? value
                 : -std::numeric_limits<int64_t>::max();
      return true;
    }
    return !__builtin_mul_overflow(value, factor, &result);
  }

  //! Convert the epoch (in sec) to a timestamp
  static timestamp_t FromEpochSecondsPossiblyInfinite(int64_t s) {
    int64_t result = 0;
    if (!TryFromEpochUnits(s, Interval::MICROS_PER_SEC, result)) {
      ThrowEpochRange("S");
    }
    return timestamp_t(result);
  }
  static timestamp_t FromEpochSeconds(int64_t s) {
    D_ASSERT(timestamp_t(s).IsFinite());
    return FromEpochSecondsPossiblyInfinite(s);
  }
  //! Convert the epoch (in ms) to a timestamp
  static timestamp_t FromEpochMsPossiblyInfinite(int64_t ms) {
    int64_t result = 0;
    if (!TryFromEpochUnits(ms, Interval::MICROS_PER_MSEC, result)) {
      ThrowEpochRange("MS");
    }
    return timestamp_t(result);
  }
  static timestamp_t FromEpochMs(int64_t ms) {
    D_ASSERT(timestamp_ms_t(ms).IsFinite());
    return FromEpochMsPossiblyInfinite(ms);
  }
  [[noreturn, gnu::noinline]] static void ThrowEpochRange(const char* unit);
  //! Convert the epoch (in microseconds) to a timestamp
  static timestamp_t FromEpochMicroSeconds(int64_t micros) {
    return timestamp_t(micros);
  }
  //! Convert the epoch (in nanoseconds) to a timestamp
  static timestamp_t FromEpochNanoSecondsPossiblyInfinite(int64_t nanos) {
    if (nanos == std::numeric_limits<int64_t>::max()) {
      return timestamp_t::infinity();
    }
    if (nanos == -std::numeric_limits<int64_t>::max()) {
      return timestamp_t::ninfinity();
    }
    return timestamp_t(nanos / Interval::NANOS_PER_MICRO);
  }

  //! Try convert a timestamp to epoch (in nanoseconds)
  static bool TryGetEpochNanoSeconds(timestamp_t timestamp, int64_t& result);
  //! Convert the epoch (in ms) to a timestamp
  static int64_t GetEpochMs(timestamp_t timestamp);
  //! Convert a timestamp to epoch (in microseconds)
  static int64_t GetEpochMicroSeconds(timestamp_t timestamp) {
    return timestamp.value;
  }
  static int64_t GetEpochNanoSeconds(timestamp_ns_t timestamp);
  //! Convert a timestamp to a Julian Day
  static double GetJulianDay(timestamp_t timestamp);

  //! Decompose a timestamp into its components
  static TimestampComponents GetComponents(timestamp_t timestamp);

  static bool TryParseUTCOffset(const char* str, idx_t& pos, idx_t len, int& hh,
                                int& mm, int& ss, bool strict = true);

  static std::string FormatError(std::string_view str);
  static std::string UnsupportedTimezoneError(std::string_view str);
  static std::string RangeError(std::string_view str) {
    return absl::StrCat("timestamp field value out of range: \"", str, "\"");
  }
};

}  // namespace duckdb
