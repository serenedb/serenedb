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

#include "iresearch/common/types/timestamp_tz_text.hpp"

#include <atomic>
#include <cstring>

#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/types/civil_date.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/icu/icu-helpers.hpp"

namespace duckdb {

namespace {

std::atomic<uint64_t> next_zone_id {1};

char *WriteUtcSuffix(char *out) {
	memcpy(out, "+00", 3);
	return out + 3;
}

struct NanosInstant {
	int64_t micros;
	int64_t nanos;
};

NanosInstant SplitNanos(int64_t value) {
	auto micros = value / Interval::NANOS_PER_MICRO;
	auto nanos = value % Interval::NANOS_PER_MICRO;
	if (nanos < 0) {
		micros--;
		nanos += Interval::NANOS_PER_MICRO;
	}
	return {micros, nanos};
}

TimestampComponents CivilFields(int64_t value, int64_t offset, int64_t units_per_day) {
	int64_t days = 0;
	int64_t time = 0;
	if (units_per_day == CIVIL_NANOS_PER_DAY) {
		SplitCivilDays<CIVIL_NANOS_PER_DAY>(value, offset, days, time);
	} else {
		SplitCivilDays<CIVIL_MICROS_PER_DAY>(value, offset, days, time);
	}
	TimestampComponents fields;
	const auto nanos = units_per_day == CIVIL_NANOS_PER_DAY ? time % Interval::NANOS_PER_MICRO : 0;
	const auto micros = units_per_day == CIVIL_NANOS_PER_DAY ? time / Interval::NANOS_PER_MICRO : time;
	Date::Convert(date_t(static_cast<int32_t>(days)), fields.year, fields.month, fields.day);
	Time::Convert(dtime_t(micros), fields.hour, fields.minute, fields.second, fields.microsecond);
	fields.nanosecond = static_cast<int16_t>(nanos);
	return fields;
}

char *WriteTimestampFields(TimestampComponents fields, char *out) {
	char micro_buffer[9];
	const auto time_length = TimeToStringCast::MicrosLength(fields.microsecond, micro_buffer, fields.nanosecond);
	out += DateToStringCast::WriteFields(fields.year, fields.month, fields.day, out);
	*out++ = ' ';
	TimeToStringCast::Format(out, time_length, fields.hour, fields.minute, fields.second, 0, micro_buffer);
	return out + time_length;
}

char *WriteZonedNanos(timestamp_tz_ns_t instant, const TimestampTzZone &zone, int32_t &offset_secs, char *out) {
	const auto split = SplitNanos(instant.value);
	if (!zone.Gregorian()) {
		TimestampComponents fields;
		offset_secs = zone.LocalFields(timestamp_tz_t(split.micros), fields);
		fields.nanosecond = static_cast<int16_t>(split.nanos);
		return WriteTimestampFields(fields, out);
	}
	const auto offset = zone.Offset(split.micros);
	offset_secs = static_cast<int32_t>(offset / Interval::MICROS_PER_SEC);
	int64_t days = 0;
	int64_t time = 0;
	SplitCivilDays<CIVIL_NANOS_PER_DAY>(instant.value, offset * Interval::NANOS_PER_MICRO, days, time);
	if (const auto size = FormatCivilTimestamp<9>(out, days, static_cast<uint64_t>(time))) {
		return out + size;
	}
	return WriteTimestampFields(CivilFields(instant.value, offset * Interval::NANOS_PER_MICRO, CIVIL_NANOS_PER_DAY),
	                            out);
}

} // namespace

TimestampTzZone::TimestampTzZone(std::shared_ptr<const ZoneLUT> lut_p, std::shared_ptr<const TimeZone> time_zone_p,
                                 std::shared_ptr<const Calendar> calendar_p)
    : lut(std::move(lut_p)), time_zone(std::move(time_zone_p)), calendar(std::move(calendar_p)),
      id(next_zone_id.fetch_add(1, std::memory_order_relaxed)) {
}

std::shared_ptr<const TimestampTzZone> TimestampTzZone::ForTimeZone(const TimeZone &time_zone) {
	auto lut = ZoneLUT::Get(time_zone);
	if (lut && lut->HasFixedOffset() && lut->FixedOffset() == 0) {
		return nullptr;
	}
	return std::make_shared<TimestampTzZone>(std::move(lut), std::shared_ptr<const TimeZone>(time_zone.Copy()), nullptr);
}

std::shared_ptr<const TimestampTzZone> TimestampTzZone::ForCalendar(const Calendar &calendar) {
	const auto &time_zone = calendar.GetTimeZone();
	if (strcmp(calendar.GetType(), "gregorian") == 0) {
		return ForTimeZone(time_zone);
	}
	return std::make_shared<TimestampTzZone>(ZoneLUT::Get(time_zone), std::shared_ptr<const TimeZone>(time_zone.Copy()),
	                                        std::shared_ptr<const Calendar>(calendar.Copy()));
}

int32_t TimestampTzZone::LocalFields(timestamp_tz_t instant, TimestampComponents &fields) const {
	struct ThreadCalendar {
		uint64_t zone = 0;
		CalendarPtr calendar;
	};
	thread_local ThreadCalendar local;
	if (local.zone != id) {
		local.calendar = calendar->Copy();
		local.zone = id;
	}
	auto cal = local.calendar.get();
	fields = ICUHelpers::GetComponents(instant, cal);
	return (ICUHelpers::ExtractField(cal, CAL_ZONE_OFFSET) + ICUHelpers::ExtractField(cal, CAL_DST_OFFSET)) /
	       Interval::MSECS_PER_SEC;
}

int64_t TimestampTzZone::OffsetMicros(int64_t instant) const {
	int32_t raw = 0;
	int32_t dst = 0;
	time_zone->GetOffset(instant / Interval::MICROS_PER_MSEC, raw, dst);
	return int64_t(raw + dst) * Interval::MICROS_PER_MSEC;
}

char *WritePostgresTimestampTz(timestamp_tz_t instant, const TimestampTzZone *zone, char *out) {
	const timestamp_t timestamp(instant.value);
	if (!zone || !timestamp.IsFinite()) {
		out += TimestampToStringCast::Write(timestamp, out);
		return timestamp.IsFinite() ? WriteUtcSuffix(out) : out;
	}
	if (!zone->Gregorian()) {
		TimestampComponents fields;
		const auto offset_secs = zone->LocalFields(instant, fields);
		out = WriteTimestampFields(fields, out);
		return out + Time::WriteUTCOffset(offset_secs, true, out);
	}
	const auto offset_secs = static_cast<int32_t>(zone->Offset(instant.value) / Interval::MICROS_PER_SEC);
	int64_t days = 0;
	int64_t time = 0;
	SplitCivilDays<CIVIL_MICROS_PER_DAY>(instant.value, int64_t(offset_secs) * Interval::MICROS_PER_SEC, days, time);
	if (const auto size = FormatCivilTimestamp<6>(out, days, static_cast<uint64_t>(time))) {
		out += size;
	} else {
		out = WriteTimestampFields(
		    CivilFields(instant.value, int64_t(offset_secs) * Interval::MICROS_PER_SEC, CIVIL_MICROS_PER_DAY), out);
	}
	return out + Time::WriteUTCOffset(offset_secs, true, out);
}

char *WriteDuckDBTimestampTz(timestamp_tz_t instant, const TimestampTzZone *zone, char *out) {
	const timestamp_t timestamp(instant.value);
	if (!timestamp.IsFinite()) {
		return out + TimestampToStringCast::Write(timestamp, out);
	}
	if (!zone) {
		return WriteUtcSuffix(out + TimestampToStringCast::Write(timestamp, out));
	}
	if (!zone->Gregorian()) {
		TimestampComponents fields;
		const auto offset_secs = zone->LocalFields(instant, fields);
		out = WriteTimestampFields(fields, out);
		return out + Time::WriteUTCOffset(offset_secs, false, out);
	}
	const auto offset = zone->Offset(instant.value);
	int64_t local = 0;
	if (TryAddOperator::Operation(instant.value, offset, local)) {
		out += TimestampToStringCast::Write(timestamp_t(local), out);
	} else {
		out = WriteTimestampFields(CivilFields(instant.value, offset, CIVIL_MICROS_PER_DAY), out);
	}
	return out + Time::WriteUTCOffset(static_cast<int32_t>(offset / Interval::MICROS_PER_SEC), false, out);
}

char *WritePostgresTimestampTz(timestamp_tz_ns_t instant, const TimestampTzZone *zone, char *out) {
	const timestamp_ns_t timestamp(instant.value);
	if (!timestamp.IsFinite()) {
		return out + TimestampToStringCast::Write(timestamp, out);
	}
	if (!zone) {
		return WriteUtcSuffix(out + TimestampToStringCast::Write(timestamp, out));
	}
	int32_t offset_secs = 0;
	out = WriteZonedNanos(instant, *zone, offset_secs, out);
	return out + Time::WriteUTCOffset(offset_secs, true, out);
}

char *WriteDuckDBTimestampTz(timestamp_tz_ns_t instant, const TimestampTzZone *zone, char *out) {
	const timestamp_ns_t timestamp(instant.value);
	if (!timestamp.IsFinite()) {
		return out + TimestampToStringCast::Write(timestamp, out);
	}
	if (!zone) {
		return WriteUtcSuffix(out + TimestampToStringCast::Write(timestamp, out));
	}
	int32_t offset_secs = 0;
	out = WriteZonedNanos(instant, *zone, offset_secs, out);
	return out + Time::WriteUTCOffset(offset_secs, false, out);
}

} // namespace duckdb
