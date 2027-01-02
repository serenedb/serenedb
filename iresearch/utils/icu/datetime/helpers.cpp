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

#include "iresearch/utils/icu/datetime/helpers.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_join.h>

#include <utility>
#include <vector>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/time_zone_names.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/calendar.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {
namespace {

std::unique_ptr<TimeZone> GetTimeZoneInternal(
  std::string_view tz_str, std::string* resolved,
  std::vector<std::string>* candidates) {
  if (auto tz = TimeZone::TryCreate(tz_str)) {
    return tz;
  }

  // Try to be friendlier
  // Go through all the zone names and look for a case insensitive match
  // If we don't find one, make a suggestion
  for (const auto& candidate : TimeZone::GetAvailableIds()) {
    if (absl::EqualsIgnoreCase(candidate, tz_str)) {
      // case insensitive match - return this timezone instead
      if (resolved) {
        *resolved = candidate;
      }
      return TimeZone::TryCreate(candidate);
    }
    if (candidates) {
      candidates->emplace_back(candidate);
    }
  }
  return nullptr;
}

std::unique_ptr<TimeZone> TryGetAbbreviationTimeZone(std::string_view name) {
  const auto abbreviation = TimeZoneNames::FindAbbreviation(name);
  if (!abbreviation) {
    return nullptr;
  }
  if (!abbreviation->zone.empty()) {
    return TimeZone::TryCreate(abbreviation->zone);
  }
  return TimeZone::TryCreate(TimeZone::FixedOffsetId(abbreviation->utc_offset));
}

}  // namespace

std::unique_ptr<TimeZone> ICUHelpers::TryGetTimeZone(std::string_view tz_str) {
  return GetTimeZoneInternal(tz_str, nullptr, nullptr);
}

std::unique_ptr<TimeZone> ICUHelpers::GetTimeZone(
  std::string& tz_str, std::unique_ptr<irs::pg::SqlErrorData>* error) {
  std::vector<std::string> candidates;
  std::string resolved;
  auto tz = GetTimeZoneInternal(tz_str, &resolved, &candidates);
  if (tz) {
    if (!resolved.empty()) {
      tz_str = std::move(resolved);
    }
    return tz;
  }
  auto unknown = irs::pg::NewError(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Unknown TimeZone '", tz_str, "'!"),
    ERR_HINT(
      "Candidate time zones: \"",
      absl::StrJoin(StringUtil::TopNJaroWinkler(candidates, tz_str), "\", \""),
      "\""));
  if (!error) {
    irs::ThrowSqlError(std::move(*unknown));
  }
  *error = std::move(unknown);
  return nullptr;
}

std::unique_ptr<TimeZone> ICUHelpers::TryGetInputTimeZone(
  std::string_view tz_str) {
  if (auto tz = TryGetAbbreviationTimeZone(tz_str)) {
    return tz;
  }
  return TryGetTimeZone(tz_str);
}

std::unique_ptr<TimeZone> ICUHelpers::GetInputTimeZone(
  std::string& tz_str, std::unique_ptr<irs::pg::SqlErrorData>* error) {
  if (auto tz = TryGetAbbreviationTimeZone(tz_str)) {
    return tz;
  }
  return GetTimeZone(tz_str, error);
}

uint64_t ICUHelpers::SetTime(Calendar* calendar, timestamp_tz_t date) {
  int64_t millis = date.value / Interval::MICROS_PER_MSEC;
  int64_t micros = date.value % Interval::MICROS_PER_MSEC;
  if (micros < 0) {
    --millis;
    micros += Interval::MICROS_PER_MSEC;
  }

  calendar->SetTime(millis);
  return uint64_t(micros);
}

int32_t ICUHelpers::ExtractField(Calendar* calendar, CalendarField field) {
  const auto result = calendar->Get(field);
  // a date the calendar cannot represent is something the query asked for, not
  // a defect
  if (calendar->HasFailed()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Unable to extract calendar part"));
  }
  return result;
}

TimestampComponents ICUHelpers::GetComponents(timestamp_tz_t ts,
                                              Calendar* calendar) {
  // Get the parts in the given time zone
  uint64_t micros = SetTime(calendar, ts);

  TimestampComponents ts_data;
  ts_data.year = ExtractField(calendar, CAL_EXTENDED_YEAR);
  ts_data.month = ExtractField(calendar, CAL_MONTH) + 1;
  ts_data.day = ExtractField(calendar, CAL_DATE);

  ts_data.hour = ExtractField(calendar, CAL_HOUR_OF_DAY);
  ts_data.minute = ExtractField(calendar, CAL_MINUTE);
  ts_data.second = ExtractField(calendar, CAL_SECOND);
  ts_data.microsecond = UnsafeNumericCast<int32_t>(
    ExtractField(calendar, CAL_MILLISECOND) * Interval::MICROS_PER_MSEC +
    micros);
  ts_data.nanosecond = 0;
  return ts_data;
}

uint64_t ICUHelpers::SetComponents(Calendar* calendar,
                                   const TimestampComponents& local) {
  constexpr auto MICROS_PER_MSEC = int32_t(Interval::MICROS_PER_MSEC);
  calendar->Set(CAL_EXTENDED_YEAR, local.year);
  calendar->Set(CAL_MONTH, local.month - 1);
  calendar->Set(CAL_DATE, local.day);
  calendar->Set(CAL_HOUR_OF_DAY, local.hour);
  calendar->Set(CAL_MINUTE, local.minute);
  calendar->Set(CAL_SECOND, local.second);
  calendar->Set(CAL_MILLISECOND, local.microsecond / MICROS_PER_MSEC);
  calendar->Clear(CAL_ZONE_OFFSET);
  calendar->Clear(CAL_DST_OFFSET);
  return uint64_t(local.microsecond % MICROS_PER_MSEC);
}

}  // namespace duckdb
