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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <utility>
#include <vector>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/time_zone_names.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/calendar.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {
namespace {

std::unique_ptr<TimeZone> GetNormalizedTimeZone(std::string_view tz_str,
                                                std::string* resolved) {
  auto tz = TimeZone::TryCreate(tz_str);
  if (tz) {
    return tz;
  }

  if (!tz_str.empty() && (tz_str[0] == '+' || tz_str[0] == '-')) {
    auto mapped =
      absl::StrCat(tz_str[0] == '+' ? "GMT-" : "GMT+", tz_str.substr(1));
    tz = TimeZone::TryCreate(mapped);
    if (tz) {
      if (resolved) {
        *resolved = std::move(mapped);
      }
      return tz;
    }
  }

  // Map UTC±NN00 to Etc/UTC±N
  do {
    if (tz_str.size() <= 4) {
      break;
    }
    if (tz_str.compare(0, 3, "UTC")) {
      break;
    }

    idx_t pos = 3;
    const auto utc = tz_str[pos++];
    // Invert the sign (UTC and Etc use opposite sign conventions)
    // https://en.wikipedia.org/wiki/Tz_database#Area
    auto sign = utc;
    if (utc == '+') {
      sign = '-';
    } else if (utc == '-') {
      sign = '+';
    } else {
      break;
    }

    auto remainder = tz_str.substr(pos);
    if (!absl::c_all_of(remainder, [](char ch) {
          return ch == ':' || absl::ascii_isdigit(ch);
        })) {
      break;
    }

    // Step 1: Strip leading zeros
    remainder.remove_prefix(
      std::min(remainder.find_first_not_of('0'), remainder.size()));

    // Step 2: Parse hours based on whether colon is present
    std::string_view hours_str;
    auto colon_idx = remainder.find(':');
    if (colon_idx != std::string_view::npos) {
      // Has colon: split by colon, part before colon is hours
      hours_str = remainder.substr(0, colon_idx);
    } else if (remainder.size() <= 2) {
      // 1-2 digits: entire string is hours
      hours_str = remainder;
    } else {
      // No colon, 3+ digits: HHMM format, last 2 are minutes, rest are hours
      hours_str = remainder.substr(0, remainder.size() - 2);
    }

    // Build the mapped timezone string
    auto mapped = absl::StrCat(
      "Etc/GMT", hours_str.empty() ? "+0" : std::string_view(&sign, 1),
      hours_str);
    // Final sanity check
    tz = TimeZone::TryCreate(mapped);
    if (tz) {
      if (resolved) {
        *resolved = std::move(mapped);
      }
      return tz;
    }
  } while (false);

  return nullptr;
}

std::unique_ptr<TimeZone> GetTimeZoneInternal(
  std::string_view tz_str, std::string* resolved,
  std::vector<std::string>* candidates) {
  auto tz = GetNormalizedTimeZone(tz_str, resolved);
  if (tz) {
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
  const auto magnitude = abbreviation->utc_offset < 0
                           ? -abbreviation->utc_offset
                           : abbreviation->utc_offset;
  return TimeZone::TryCreate(
    absl::StrCat("GMT", abbreviation->utc_offset < 0 ? "-" : "+",
                 absl::Dec(magnitude / 3600, absl::kZeroPad2), ":",
                 absl::Dec(magnitude / 60 % 60, absl::kZeroPad2), ":",
                 absl::Dec(magnitude % 60, absl::kZeroPad2)));
}

}  // namespace

std::unique_ptr<TimeZone> ICUHelpers::TryGetTimeZone(std::string_view tz_str) {
  return GetTimeZoneInternal(tz_str, nullptr, nullptr);
}

std::unique_ptr<TimeZone> ICUHelpers::GetTimeZone(std::string& tz_str,
                                                  std::string* error_message) {
  std::vector<std::string> candidates;
  std::string resolved;
  auto tz = GetTimeZoneInternal(tz_str, &resolved, &candidates);
  if (tz) {
    if (!resolved.empty()) {
      tz_str = std::move(resolved);
    }
    return tz;
  }
  std::string candidate_str = StringUtil::CandidatesMessage(
    StringUtil::TopNJaroWinkler(candidates, tz_str), "Candidate time zones");
  if (error_message) {
    *error_message =
      absl::StrCat("Unknown TimeZone '", tz_str, "'!\n", candidate_str);
    return nullptr;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Unknown TimeZone '", tz_str, "'!\n", candidate_str));
}

std::unique_ptr<TimeZone> ICUHelpers::TryGetInputTimeZone(
  std::string_view tz_str) {
  if (auto tz = TryGetAbbreviationTimeZone(tz_str)) {
    return tz;
  }
  return TryGetTimeZone(tz_str);
}

std::unique_ptr<TimeZone> ICUHelpers::GetInputTimeZone(
  std::string& tz_str, std::string* error_message) {
  if (auto tz = TryGetAbbreviationTimeZone(tz_str)) {
    return tz;
  }
  return GetTimeZone(tz_str, error_message);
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

}  // namespace duckdb
