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

#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/icu/datetime/tz_calendar.hpp"

namespace duckdb {

struct ICUHelpers {
  //! Tries to get a time zone - returns nullptr if the timezone is not found
  static std::unique_ptr<TimeZone> TryGetTimeZone(std::string_view tz_str);
  //! Gets a time zone - throws an error if the timezone is not found
  static std::unique_ptr<TimeZone> GetTimeZone(
    std::string& tz_str, std::string* error_message = nullptr);
  static std::unique_ptr<TimeZone> TryGetInputTimeZone(std::string_view tz_str);
  static std::unique_ptr<TimeZone> GetInputTimeZone(
    std::string& tz_str, std::string* error_message = nullptr);

  static TimestampComponents GetComponents(timestamp_tz_t ts,
                                           Calendar* calendar);
};

}  // namespace duckdb
