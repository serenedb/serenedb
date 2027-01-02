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

#include <memory>

#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/icu/datetime/tz_calendar.hpp"

namespace duckdb {

struct ICUHelpers {
  //! Tries to get a time zone - returns nullptr if the timezone is not found
  static std::unique_ptr<TimeZone> TryGetTimeZone(std::string_view tz_str);
  //! Gets a time zone - throws an error if the timezone is not found
  static std::unique_ptr<TimeZone> GetTimeZone(
    std::string& tz_str,
    std::unique_ptr<irs::pg::SqlErrorData>* error = nullptr);
  static std::unique_ptr<TimeZone> TryGetInputTimeZone(std::string_view tz_str);
  static std::unique_ptr<TimeZone> GetInputTimeZone(
    std::string& tz_str,
    std::unique_ptr<irs::pg::SqlErrorData>* error = nullptr);

  //! Sets the calendar to the timestamp, returning the unused µs part
  static uint64_t SetTime(Calendar* calendar, timestamp_tz_t date);
  //! Extracts the field from the calendar
  static int32_t ExtractField(Calendar* calendar, CalendarField field);
  static void UseISOWeeks(Calendar* calendar) {
    calendar->SetFirstDayOfWeek(CAL_MONDAY);
    calendar->SetMinimalDaysInFirstWeek(4);
  }
  static int32_t ExtractISOField(Calendar* calendar, CalendarField field) {
    UseISOWeeks(calendar);
    return ExtractField(calendar, field);
  }
  static TimestampComponents GetComponents(timestamp_tz_t ts,
                                           Calendar* calendar);
  static uint64_t SetComponents(Calendar* calendar,
                                const TimestampComponents& local);
};

}  // namespace duckdb
