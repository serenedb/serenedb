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

#include <cstring>

#include "iresearch/types/date.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/icu/datetime/timestamp_tz_zone.hpp"

namespace duckdb {

constexpr idx_t TIMESTAMP_TZ_TEXT_MAX = 64;

inline constexpr size_t kIsoTimestampMax = TimestampToStringCast::MAX_LENGTH;
char* WriteIsoDate(date_t date, char* out);
char* WriteIsoTimestamp(timestamp_t timestamp, char* out);

char* WriteRareDate(date_t date, char* out);

inline char* WritePostgresDate(date_t date, char* out) {
  if (date.days >= CIVIL_FOUR_DIGIT_MIN_DAYS &&
      date.days <= CIVIL_FOUR_DIGIT_MAX_DAYS) {
    return out + FormatCivilDate(out, date.days);
  }
  return WriteRareDate(date, out);
}

inline char* WriteUtcSuffix(char* out) {
  memcpy(out, "+00", 3);
  return out + 3;
}

char* WritePostgresTimestamp(timestamp_t timestamp, char* out);
char* WritePostgresTimestampTz(timestamp_tz_t instant,
                               const TimestampTzZone* zone, char* out);
char* WriteDuckDBTimestampTz(timestamp_tz_t instant,
                             const TimestampTzZone* zone, char* out);
char* WriteZonedNanos(timestamp_tz_ns_t instant, const TimestampTzZone& zone,
                      char* out);

inline char* WriteDuckDBTimestampTz(timestamp_tz_ns_t instant,
                                    const TimestampTzZone* zone, char* out) {
  const timestamp_ns_t timestamp(instant.value);
  if (zone && timestamp.IsFinite()) {
    return WriteZonedNanos(instant, *zone, out);
  }
  out += TimestampToStringCast::Write(timestamp, out);
  return timestamp.IsFinite() ? WriteUtcSuffix(out) : out;
}

}  // namespace duckdb
