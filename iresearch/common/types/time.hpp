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

#pragma once

#include <optional>

#include "iresearch/common/types.hpp"
#include "iresearch/common/types/datetime.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/timestamp_base.hpp"

namespace duckdb {

//! The Time class is a static class that holds helper functions for the Time
//! type.
class Time {
 public:
  static dtime_t FromCString(const char* buf, idx_t len, bool strict = false,
                             optional_ptr<int32_t> nanos = nullptr);
  static bool TryConvertTime(const char* buf, idx_t len, idx_t& pos,
                             dtime_t& result, bool strict = false,
                             optional_ptr<int32_t> nanos = nullptr);
  static bool TryConvertTimeTZ(const char* buf, idx_t len, idx_t& pos,
                               dtime_tz_t& result, bool& has_offset,
                               string_t& zone,
                               std::optional<timestamp_t>& local,
                               bool strict = false,
                               optional_ptr<int32_t> nanos = nullptr);
  static bool TryConvertTimeTZ(const char* buf, idx_t len, idx_t& pos,
                               dtime_tz_t& result, bool& has_offset,
                               bool strict = false,
                               optional_ptr<int32_t> nanos = nullptr);
  // No hour limit
  static bool TryConvertInterval(const char* buf, idx_t len, idx_t& pos,
                                 dtime_t& result, bool strict = false,
                                 optional_ptr<int32_t> nanos = nullptr);
  static bool TryParseMeridiem(const char* buf, idx_t len, idx_t& pos,
                               dtime_t& time);
  static idx_t FieldsEnd(const char* buf, idx_t len);

  //! Convert a UTC offset to ±HH[:MM]
  static std::string ToUTCOffset(int hour_offset, int minute_offset);
  static constexpr idx_t UTC_OFFSET_MAX_LENGTH = 1 + 2 + 1 + 2 + 1 + 2;
  static idx_t WriteUTCOffset(int32_t offset_secs, char* data);

  static dtime_t FromTime(int32_t hour, int32_t minute, int32_t second,
                          int32_t microseconds = 0);
  static int64_t ToNanoTime(int32_t hour, int32_t minute, int32_t second,
                            int32_t nanoseconds = 0);

  //! Normalize a TIME_TZ by adding the offset to the time part and returning
  //! the TIME
  static dtime_t NormalizeTimeTZ(dtime_tz_t timetz);
  //! The time at +00 of a moment that dtime_tz_t::utc_micros counts, which can
  //! be on the day before or after
  static dtime_tz_t FromUTCMicros(int64_t micros);

  //! Extract the time from a given timestamp object
  static void Convert(dtime_t time, int32_t& out_hour, int32_t& out_min,
                      int32_t& out_sec, int32_t& out_micros);

  static std::string ConversionError(std::string_view str);
  static std::string ConversionError(string_t str);

  static dtime_t FromTimeMs(int64_t time_ms);
  static dtime_t FromTimeNs(int64_t time_ns);

  static bool IsValidTime(int32_t hour, int32_t minute, int32_t second,
                          int32_t microseconds);
  static bool InDay(int64_t value, int64_t units_per_day) {
    return value >= 0 && value <= units_per_day;
  }
  [[noreturn]] static void ThrowOutsideDay(const char* source, int64_t value);
  static int64_t CheckInDay(int64_t value, int64_t units_per_day,
                            const char* source) {
    if (!InDay(value, units_per_day)) {
      ThrowOutsideDay(source, value);
    }
    return value;
  }

 private:
  static bool TryConvertInternal(const char* buf, idx_t len, idx_t& pos,
                                 dtime_t& result, bool strict,
                                 optional_ptr<int32_t> nanos = nullptr);
};

}  // namespace duckdb
