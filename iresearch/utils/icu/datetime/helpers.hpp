//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-helpers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/icu/datetime/tz_calendar.hpp"

namespace duckdb {

struct ICUHelpers {
	//! Tries to get a time zone - returns nullptr if the timezone is not found
	static std::unique_ptr<TimeZone> TryGetTimeZone(std::string_view tz_str);
	//! Gets a time zone - throws an error if the timezone is not found
	static std::unique_ptr<TimeZone> GetTimeZone(std::string &tz_str, std::string *error_message = nullptr);
	static std::unique_ptr<TimeZone> TryGetInputTimeZone(std::string_view tz_str);
	static std::unique_ptr<TimeZone> GetInputTimeZone(std::string &tz_str, std::string *error_message = nullptr);

	//! Sets the calendar to the timestamp, returning the unused µs part
	static uint64_t SetTime(Calendar *calendar, timestamp_tz_t date);
	//! Extracts the field from the calendar
	static int32_t ExtractField(Calendar *calendar, CalendarField field);
	static TimestampComponents GetComponents(timestamp_tz_t ts, Calendar *calendar);
};

} // namespace duckdb
