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

#include "iresearch/types/text/timestamp.hpp"

#include <algorithm>
#include <cstring>
#include <utility>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"

namespace duckdb {
namespace {

int32_t EraYear(int32_t year) { return year > 0 ? year : 1 - year; }

char* WriteEra(int32_t year, char* out) {
  if (year > 0) {
    return out;
  }
  memcpy(out, " BC", 3);
  return out + 3;
}

struct NanosInstant {
  int64_t micros;
  int64_t nanos;
};

NanosInstant SplitNanos(int64_t value) {
  return {
    DateTrunc::FloorDiv(value, Interval::NANOS_PER_MICRO),
    DateTrunc::FloorMod(value, Interval::NANOS_PER_MICRO),
  };
}

TimestampComponents CivilFields(int64_t value, int64_t offset,
                                int64_t units_per_day) {
  int64_t days = 0;
  int64_t time = 0;
  if (units_per_day == CIVIL_NANOS_PER_DAY) {
    SplitCivilDays<CIVIL_NANOS_PER_DAY>(value, offset, days, time);
  } else {
    SplitCivilDays<CIVIL_MICROS_PER_DAY>(value, offset, days, time);
  }
  TimestampComponents fields;
  const auto nanos =
    units_per_day == CIVIL_NANOS_PER_DAY ? time % Interval::NANOS_PER_MICRO : 0;
  const auto micros = units_per_day == CIVIL_NANOS_PER_DAY
                        ? time / Interval::NANOS_PER_MICRO
                        : time;
  Date::Convert(date_t(static_cast<int32_t>(days)), fields.year, fields.month,
                fields.day);
  Time::Convert(dtime_t(micros), fields.hour, fields.minute, fields.second,
                fields.microsecond);
  fields.nanosecond = static_cast<int16_t>(nanos);
  return fields;
}

char* WriteTimestampFields(const TimestampComponents& fields, char* out) {
  out +=
    DateToStringCast::WriteFields(fields.year, fields.month, fields.day, out);
  *out++ = ' ';
  const auto time = Time::FromTime(fields.hour, fields.minute, fields.second,
                                   fields.microsecond);
  return out + WriteCivilTime<9>(out, time.value * Interval::NANOS_PER_MICRO +
                                        fields.nanosecond);
}

template<int64_t UNITS_PER_DAY>
char* WriteLocalTimestamp(int64_t instant, int64_t offset, char* out) {
  if (const auto size =
        FormatCivilInstant<UNITS_PER_DAY>(out, instant, offset)) {
    return out + size;
  }
  return WriteTimestampFields(CivilFields(instant, offset, UNITS_PER_DAY), out);
}

char* WritePostgresTimestampTzFields(TimestampComponents fields,
                                     int32_t offset_secs, char* out) {
  const auto year = std::exchange(fields.year, EraYear(fields.year));
  out = WriteTimestampFields(fields, out);
  out += Time::WriteUTCOffset(offset_secs, out);
  return WriteEra(year, out);
}

}  // namespace

char* WriteRareDate(date_t date, char* out) {
  if (!date.IsFinite()) {
    return out + DateToStringCast::Write(date, out);
  }
  int32_t year = 0;
  int32_t month = 0;
  int32_t day = 0;
  Date::Convert(date, year, month, day);
  out += DateToStringCast::WriteFields(EraYear(year), month, day, out);
  return WriteEra(year, out);
}

char* WriteIsoDate(date_t date, char* out) {
  if (date.days >= CIVIL_FOUR_DIGIT_MIN_DAYS &&
      date.days <= CIVIL_FOUR_DIGIT_MAX_DAYS) {
    return out + FormatCivilDate(out, date.days);
  }
  int32_t year;
  int32_t month;
  int32_t day;
  Date::Convert(date, year, month, day);
  if (year < 0) {
    *out++ = '-';
    year = -year;
  }
  constexpr idx_t kYearDigits = 4;
  constexpr idx_t kMonthAndDay = 6;
  const auto digits = std::max<idx_t>(
    kYearDigits,
    NumericHelper::UnsignedLength<uint32_t>(static_cast<uint32_t>(year)));
  DateToStringCast::Format(out, year, month, day, digits, /*add_bc=*/false);
  return out + digits + kMonthAndDay;
}

char* WriteIsoTimestamp(timestamp_t timestamp, char* out) {
  constexpr size_t kDateSize = 10;
  if (const auto size =
        FormatCivilInstant<CIVIL_MICROS_PER_DAY>(out, timestamp.value)) {
    out[kDateSize] = 'T';
    return out + size;
  }
  date_t date;
  dtime_t time;
  Timestamp::Convert(timestamp, date, time);
  out = WriteIsoDate(date, out);
  *out++ = 'T';
  return out + TimeToStringCast::Write(time, out);
}

char* WritePostgresTimestamp(timestamp_t timestamp, char* out) {
  if (const auto size =
        FormatCivilInstant<CIVIL_MICROS_PER_DAY>(out, timestamp.value)) {
    return out + size;
  }
  if (!timestamp.IsFinite()) {
    return out + TimestampToStringCast::Write(timestamp, out);
  }
  auto fields = CivilFields(timestamp.value, 0, CIVIL_MICROS_PER_DAY);
  const auto year = std::exchange(fields.year, EraYear(fields.year));
  return WriteEra(year, WriteTimestampFields(fields, out));
}

char* WritePostgresTimestampTz(timestamp_tz_t instant,
                               const TimestampTzZone* zone, char* out) {
  const timestamp_t timestamp(instant.value);
  if (!timestamp.IsFinite()) {
    return out + TimestampToStringCast::Write(timestamp, out);
  }
  if (!zone) {
    if (const auto size =
          FormatCivilInstant<CIVIL_MICROS_PER_DAY>(out, instant.value)) {
      return WriteUtcSuffix(out + size);
    }
    return WritePostgresTimestampTzFields(
      CivilFields(instant.value, 0, CIVIL_MICROS_PER_DAY), 0, out);
  }
  if (!zone->Gregorian()) {
    TimestampComponents fields;
    const auto offset_secs = zone->LocalFields(instant, fields);
    return WritePostgresTimestampTzFields(fields, offset_secs, out);
  }
  const auto offset = zone->Offset(instant.value);
  const auto offset_secs =
    static_cast<int32_t>(offset / Interval::MICROS_PER_SEC);
  if (const auto size =
        FormatCivilInstant<CIVIL_MICROS_PER_DAY>(out, instant.value, offset)) {
    out += size;
    return out + Time::WriteUTCOffset(offset_secs, out);
  }
  return WritePostgresTimestampTzFields(
    CivilFields(instant.value, offset, CIVIL_MICROS_PER_DAY), offset_secs, out);
}

char* WriteDuckDBTimestampTz(timestamp_tz_t instant,
                             const TimestampTzZone* zone, char* out) {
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
    return out + Time::WriteUTCOffset(offset_secs, out);
  }
  const auto offset = zone->Offset(instant.value);
  out = WriteLocalTimestamp<CIVIL_MICROS_PER_DAY>(instant.value, offset, out);
  return out + Time::WriteUTCOffset(
                 static_cast<int32_t>(offset / Interval::MICROS_PER_SEC), out);
}

char* WriteZonedNanos(timestamp_tz_ns_t instant, const TimestampTzZone& zone,
                      char* out) {
  const auto split = SplitNanos(instant.value);
  if (!zone.Gregorian()) {
    TimestampComponents fields;
    const auto offset_secs =
      zone.LocalFields(timestamp_tz_t(split.micros), fields);
    fields.nanosecond = static_cast<int16_t>(split.nanos);
    out = WriteTimestampFields(fields, out);
    return out + Time::WriteUTCOffset(offset_secs, out);
  }
  const auto offset = zone.Offset(split.micros);
  out = WriteLocalTimestamp<CIVIL_NANOS_PER_DAY>(
    instant.value, offset * Interval::NANOS_PER_MICRO, out);
  return out + Time::WriteUTCOffset(
                 static_cast<int32_t>(offset / Interval::MICROS_PER_SEC), out);
}

}  // namespace duckdb
