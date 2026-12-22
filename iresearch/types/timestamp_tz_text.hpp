////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>

#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/icu/datetime/zone_lut.hpp"
#include "iresearch/utils/icu/datetime/calendar.hpp"

namespace duckdb {

class ClientContext;

class TimestampTzZone {
public:
	TimestampTzZone(std::shared_ptr<const ZoneLUT> lut, std::shared_ptr<const datetime::TimeZone> time_zone,
	                std::shared_ptr<const datetime::Calendar> calendar);

	static inline constinit std::shared_ptr<const TimestampTzZone> (*for_context)(ClientContext &context) = nullptr;
	static std::shared_ptr<const TimestampTzZone> ForCalendar(const datetime::Calendar &calendar);
	static std::shared_ptr<const TimestampTzZone> ForTimeZone(const datetime::TimeZone &time_zone);

	bool Gregorian() const {
		return !calendar;
	}
	int32_t LocalFields(timestamp_tz_t instant, TimestampComponents &fields) const;

	int64_t Offset(int64_t instant) const {
		int64_t offset = 0;
		if (lut && lut->TryOffset(instant, offset)) {
			return offset;
		}
		return OffsetMicros(instant);
	}

private:
	int64_t OffsetMicros(int64_t instant) const;

	std::shared_ptr<const ZoneLUT> lut;
	std::shared_ptr<const datetime::TimeZone> time_zone;
	std::shared_ptr<const datetime::Calendar> calendar;
	uint64_t id;
};

constexpr idx_t TIMESTAMP_TZ_TEXT_MAX = 64;

char *WritePostgresTimestampTz(timestamp_tz_t instant, const TimestampTzZone *zone, char *out);
char *WriteDuckDBTimestampTz(timestamp_tz_t instant, const TimestampTzZone *zone, char *out);
char *WritePostgresTimestampTz(timestamp_tz_ns_t instant, const TimestampTzZone *zone, char *out);
char *WriteDuckDBTimestampTz(timestamp_tz_ns_t instant, const TimestampTzZone *zone, char *out);

} // namespace duckdb
