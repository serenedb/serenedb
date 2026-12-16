//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/time.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional.hpp"
#include "iresearch/common/text_form.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/datetime.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/timestamp_base.hpp"
#include "iresearch/common/winapi.hpp"

namespace duckdb {

//! The Time class is a static class that holds helper functions for the Time
//! type.
class Time {
public:
	DUCKDB_API static dtime_t FromCString(const char *buf, idx_t len, bool strict = false,
	                                      optional_ptr<int32_t> nanos = nullptr);
	DUCKDB_API static bool TryConvertTime(const char *buf, idx_t len, idx_t &pos, dtime_t &result, bool strict = false,
	                                      optional_ptr<int32_t> nanos = nullptr,
	                                      optional_ptr<TextFailure> failure = nullptr);
	DUCKDB_API static bool TryConvertTimeTZ(const char *buf, idx_t len, idx_t &pos, dtime_tz_t &result,
	                                        bool &has_offset, string_t &zone, optional<timestamp_t> &local,
	                                        bool strict = false, optional_ptr<int32_t> nanos = nullptr,
	                                        optional_ptr<TextFailure> failure = nullptr);
	DUCKDB_API static bool TryConvertTimeTZ(const char *buf, idx_t len, idx_t &pos, dtime_tz_t &result,
	                                        bool &has_offset, bool strict = false,
	                                        optional_ptr<int32_t> nanos = nullptr,
	                                        optional_ptr<TextFailure> failure = nullptr);
	// No hour limit
	DUCKDB_API static bool TryConvertInterval(const char *buf, idx_t len, idx_t &pos, dtime_t &result,
	                                          bool strict = false, optional_ptr<int32_t> nanos = nullptr,
	                                          optional_ptr<TextFailure> failure = nullptr);
	DUCKDB_API static bool TryParseMeridiem(const char *buf, idx_t len, idx_t &pos, dtime_t &time,
	                                        optional_ptr<TextFailure> failure = nullptr);
	DUCKDB_API static idx_t FieldsEnd(const char *buf, idx_t len);

	//! Convert a UTC offset to ±HH[:MM]
	DUCKDB_API static string ToUTCOffset(int hour_offset, int minute_offset);
	static constexpr idx_t UTC_OFFSET_MAX_LENGTH = 1 + 2 + 1 + 2 + 1 + 2;
	DUCKDB_API static idx_t WriteUTCOffset(int32_t offset_secs, bool seconds, char *data);

	DUCKDB_API static dtime_t FromTime(int32_t hour, int32_t minute, int32_t second, int32_t microseconds = 0);
	DUCKDB_API static int64_t ToNanoTime(int32_t hour, int32_t minute, int32_t second, int32_t nanoseconds = 0);

	//! Normalize a TIME_TZ by adding the offset to the time part and returning the TIME
	DUCKDB_API static dtime_t NormalizeTimeTZ(dtime_tz_t timetz);

	//! Extract the time from a given timestamp object
	DUCKDB_API static void Convert(dtime_t time, int32_t &out_hour, int32_t &out_min, int32_t &out_sec,
	                               int32_t &out_micros);

	DUCKDB_API static string ConversionError(std::string_view str);
	DUCKDB_API static string ConversionError(string_t str);

	DUCKDB_API static dtime_t FromTimeMs(int64_t time_ms);
	DUCKDB_API static dtime_t FromTimeNs(int64_t time_ns);

	DUCKDB_API static bool IsValidTime(int32_t hour, int32_t minute, int32_t second, int32_t microseconds);
	static bool InDay(int64_t value, int64_t units_per_day) {
		return value >= 0 && value <= units_per_day;
	}
	[[noreturn]] DUCKDB_API static void ThrowOutsideDay(const char *source, int64_t value);
	static int64_t CheckInDay(int64_t value, int64_t units_per_day, const char *source) {
		if (!InDay(value, units_per_day)) {
			ThrowOutsideDay(source, value);
		}
		return value;
	}

private:
	static bool TryConvertInternal(const char *buf, idx_t len, idx_t &pos, dtime_t &result, bool strict,
	                               optional_ptr<int32_t> nanos = nullptr, optional_ptr<TextFailure> failure = nullptr);
};

} // namespace duckdb
