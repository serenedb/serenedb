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

#include "iresearch/utils/icu/datetime/timezone.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <climits>
#include <cstdlib>

#include "iresearch/types/time.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/icu/datetime/grego.hpp"

#ifdef _WIN32
#include <windows.h>
#else
#include <unistd.h>
#endif

namespace duckdb {
namespace datetime {

//===--------------------------------------------------------------------===//
// SimpleTimeZone
//===--------------------------------------------------------------------===//
SimpleTimeZone::SimpleTimeZone(std::string id_p, int32_t raw_offset_p)
  : TimeZone(std::move(id_p)),
    raw_offset(raw_offset_p),
    use_daylight(false),
    dst_savings(0),
    start(),
    end() {}

SimpleTimeZone::SimpleTimeZone(std::string id_p, int32_t raw_offset_p,
                               const TZRule& rule)
  : TimeZone(std::move(id_p)),
    raw_offset(raw_offset_p),
    use_daylight(true),
    dst_savings(rule.dst_savings * int32_t(MILLIS_PER_SECOND)),
    start(DecodeRule(rule.start_month, rule.start_day, rule.start_day_of_week,
                     rule.start_time * int32_t(MILLIS_PER_SECOND),
                     rule.start_time_mode)),
    end(DecodeRule(rule.end_month, rule.end_day, rule.end_day_of_week,
                   rule.end_time * int32_t(MILLIS_PER_SECOND),
                   rule.end_time_mode)) {
  if (dst_savings == 0) {
    dst_savings = int32_t(MILLIS_PER_HOUR);
  }
}

SimpleTimeZone::Boundary SimpleTimeZone::DecodeRule(int8_t month, int8_t day,
                                                    int8_t day_of_week,
                                                    int32_t time,
                                                    int8_t time_mode) {
  Boundary result;
  result.month = month;
  result.day = day;
  result.day_of_week = day_of_week;
  result.time = time;
  result.time_mode = TimeMode(time_mode);
  if (day_of_week == 0) {
    result.day_mode = DayMode::DAY_OF_MONTH;
  } else if (day_of_week > 0) {
    result.day_mode = DayMode::DAY_OF_WEEK_IN_MONTH;
  } else {
    result.day_of_week = static_cast<int8_t>(-day_of_week);
    if (day > 0) {
      result.day_mode = DayMode::DAY_OF_WEEK_GE_DOM;
    } else {
      result.day = static_cast<int8_t>(-day);
      result.day_mode = DayMode::DAY_OF_WEEK_LE_DOM;
    }
  }
  return result;
}

int32_t SimpleTimeZone::CompareToRule(int8_t month, int8_t month_len,
                                      int8_t prev_month_len, int8_t dom,
                                      int8_t dow, int32_t millis,
                                      int32_t millis_delta,
                                      const Boundary& rule) {
  // shift the date so that the time can be compared against the rule directly
  millis += millis_delta;
  while (millis >= MILLIS_PER_DAY) {
    millis -= int32_t(MILLIS_PER_DAY);
    ++dom;
    dow = static_cast<int8_t>(1 + (dow % 7));
    if (dom > month_len) {
      dom = 1;
      // the month is deliberately allowed to overflow past December, since the
      // result is only compared against a real month
      ++month;
    }
  }
  while (millis < 0) {
    millis += int32_t(MILLIS_PER_DAY);
    --dom;
    dow = static_cast<int8_t>(1 + ((dow + 5) % 7));
    if (dom < 1) {
      dom = prev_month_len;
      --month;
    }
  }

  if (month < rule.month) {
    return -1;
  } else if (month > rule.month) {
    return 1;
  }

  // adjust the rule day for February 29 rules in non-leap years
  auto rule_day = rule.day;
  if (rule_day > month_len) {
    rule_day = month_len;
  }

  int32_t rule_dom = 0;
  switch (rule.day_mode) {
    case DayMode::DAY_OF_MONTH:
      rule_dom = rule_day;
      break;
    case DayMode::DAY_OF_WEEK_IN_MONTH:
      // the day of week of the first of the month follows from the given day
      // and day of week
      if (rule_day > 0) {
        rule_dom =
          1 + (rule_day - 1) * 7 + (7 + rule.day_of_week - (dow - dom + 1)) % 7;
      } else {
        rule_dom = month_len + (rule_day + 1) * 7 -
                   (7 + (dow + month_len - dom) - rule.day_of_week) % 7;
      }
      break;
    case DayMode::DAY_OF_WEEK_GE_DOM:
      rule_dom = rule_day + (49 + rule.day_of_week - rule_day - dow + dom) % 7;
      break;
    case DayMode::DAY_OF_WEEK_LE_DOM:
      // note that this can be less than 1 for rules that are not well-formed
      rule_dom = rule_day - (49 - rule.day_of_week + rule_day + dow - dom) % 7;
      break;
  }

  if (dom < rule_dom) {
    return -1;
  } else if (dom > rule_dom) {
    return 1;
  }
  if (millis < rule.time) {
    return -1;
  } else if (millis > rule.time) {
    return 1;
  }
  return 0;
}

int32_t SimpleTimeZone::GetOffsetForFields(int32_t year, int8_t month,
                                           int8_t dom, int8_t dow,
                                           int32_t millis) const {
  if (!use_daylight || year < 0) {
    return raw_offset;
  }

  const auto month_len = Grego::MonthLength(year, month);
  const auto prev_month_len = Grego::PreviousMonthLength(year, month);

  // in the southern hemisphere the daylight savings period wraps around the end
  // of the year
  const auto southern = start.month > end.month;

  const auto start_compare =
    CompareToRule(month, month_len, prev_month_len, dom, dow, millis,
                  start.time_mode == TimeMode::UTC ? -raw_offset : 0, start);
  int32_t end_compare = 0;
  // in the northern hemisphere a date before the start rule can never be in the
  // daylight savings period, and in the southern hemisphere a date after the
  // start rule always is
  if (southern != (start_compare >= 0)) {
    const auto delta = end.time_mode == TimeMode::WALL  ? dst_savings
                       : end.time_mode == TimeMode::UTC ? -raw_offset
                                                        : 0;
    end_compare = CompareToRule(month, month_len, prev_month_len, dom, dow,
                                millis, delta, end);
  }

  if ((!southern && (start_compare >= 0 && end_compare < 0)) ||
      (southern && (start_compare >= 0 || end_compare < 0))) {
    return raw_offset + dst_savings;
  }
  return raw_offset;
}

void SimpleTimeZone::GetOffset(int64_t millis, int32_t& raw_offset_out,
                               int32_t& dst_offset_out) const {
  raw_offset_out = raw_offset;
  dst_offset_out = 0;

  // convert to local standard time
  millis += raw_offset;

  int32_t year;
  int8_t month, dom, dow;
  int16_t doy;
  int32_t mid;
  if (!Grego::TimeToFields(millis, year, month, dom, dow, doy, mid)) {
    return;
  }
  dst_offset_out = GetOffsetForFields(year, month, dom, dow, mid) - raw_offset;
}

void SimpleTimeZone::GetOffsetFromLocal(int64_t millis,
                                        LocalOption non_existing,
                                        LocalOption duplicated,
                                        int32_t& raw_offset_out,
                                        int32_t& dst_offset_out) const {
  raw_offset_out = raw_offset;
  dst_offset_out = 0;

  int32_t year;
  int8_t month, dom, dow;
  int16_t doy;
  int32_t mid;
  if (!Grego::TimeToFields(millis, year, month, dom, dow, doy, mid)) {
    return;
  }
  dst_offset_out = GetOffsetForFields(year, month, dom, dow, mid) - raw_offset;

  // the local time was interpreted as daylight savings time, so shift it if the
  // caller asked for the offsets before the transition instead - and the other
  // way around for duplicated times
  const auto recalculate = dst_offset_out > 0
                             ? non_existing == LocalOption::FORMER
                             : duplicated == LocalOption::FORMER;
  if (!recalculate) {
    return;
  }
  millis -= dst_savings;
  if (!Grego::TimeToFields(millis, year, month, dom, dow, doy, mid)) {
    return;
  }
  dst_offset_out = GetOffsetForFields(year, month, dom, dow, mid) - raw_offset;
}

int64_t SimpleTimeZone::GetRuleStart(const Boundary& rule, int32_t year,
                                     int32_t prev_raw_offset,
                                     int32_t prev_dst_offset) {
  const auto month_len = Grego::MonthLength(year, rule.month);
  const auto rule_day = std::min<int32_t>(rule.day, month_len);
  int64_t day = 0;
  bool after = true;
  switch (rule.day_mode) {
    case DayMode::DAY_OF_MONTH:
      day = Grego::FieldsToDay(year, rule.month, rule_day);
      break;
    case DayMode::DAY_OF_WEEK_IN_MONTH:
      if (rule_day > 0) {
        day = Grego::FieldsToDay(year, rule.month, 1) + 7 * (rule_day - 1);
      } else {
        day =
          Grego::FieldsToDay(year, rule.month, month_len) + 7 * (rule_day + 1);
        after = false;
      }
      break;
    case DayMode::DAY_OF_WEEK_GE_DOM:
      day = Grego::FieldsToDay(year, rule.month, rule_day);
      break;
    case DayMode::DAY_OF_WEEK_LE_DOM:
      day = Grego::FieldsToDay(year, rule.month, rule_day);
      after = false;
      break;
  }
  if (rule.day_mode != DayMode::DAY_OF_MONTH) {
    auto delta = rule.day_of_week - Grego::DayOfWeek(static_cast<int32_t>(day));
    if (after && delta < 0) {
      delta += 7;
    } else if (!after && delta > 0) {
      delta -= 7;
    }
    day += delta;
  }
  auto result = day * MILLIS_PER_DAY + rule.time;
  if (rule.time_mode != TimeMode::UTC) {
    result -= prev_raw_offset;
  }
  if (rule.time_mode == TimeMode::WALL) {
    result -= prev_dst_offset;
  }
  return result;
}

bool SimpleTimeZone::GetNextRuleStart(const Boundary& rule, int64_t millis,
                                      bool inclusive, int32_t prev_raw_offset,
                                      int32_t prev_dst_offset,
                                      int64_t& result) {
  int32_t year = 0;
  int8_t month, dom, dow;
  int16_t doy;
  int32_t mid;
  if (!Grego::TimeToFields(millis, year, month, dom, dow, doy, mid)) {
    if (millis > 0) {
      return false;
    }
    year = 0;
  }
  const auto first = std::max<int32_t>(year - 1, 0);
  const auto last = std::max<int32_t>(year + 1, first);
  for (auto candidate = first; candidate <= last; candidate++) {
    const auto start_time =
      GetRuleStart(rule, candidate, prev_raw_offset, prev_dst_offset);
    if (start_time > millis || (inclusive && start_time == millis)) {
      result = start_time;
      return true;
    }
  }
  return false;
}

bool SimpleTimeZone::GetNextTransition(int64_t millis, bool inclusive,
                                       TimeZoneTransition& transition) const {
  if (!use_daylight) {
    return false;
  }
  int64_t dst_start = 0;
  int64_t dst_end = 0;
  const auto has_start =
    GetNextRuleStart(start, millis, inclusive, raw_offset, 0, dst_start);
  const auto has_end =
    GetNextRuleStart(end, millis, inclusive, raw_offset, dst_savings, dst_end);
  if (has_start && (!has_end || dst_start < dst_end)) {
    transition = {dst_start, raw_offset, dst_savings};
    return true;
  }
  if (has_end) {
    transition = {dst_end, raw_offset, 0};
    return true;
  }
  return false;
}

std::unique_ptr<TimeZone> SimpleTimeZone::Copy() const {
  return std::unique_ptr<TimeZone>(new SimpleTimeZone(*this));
}

//===--------------------------------------------------------------------===//
// OlsonTimeZone
//===--------------------------------------------------------------------===//
OlsonTimeZone::OlsonTimeZone(std::string id_p, const TZZoneData& data_p)
  : TimeZone(std::move(id_p)), data(data_p), final_start_millis(0) {
  if (data.final_rule < 0) {
    return;
  }
  final_zone = std::make_unique<SimpleTimeZone>(
    std::string(), data.final_raw * int32_t(MILLIS_PER_SECOND),
    GetTZData().rules[data.final_rule]);
  // the final rule applies from the start of its first year onwards
  final_start_millis =
    Grego::FieldsToDay(data.final_year, 0, 1) * MILLIS_PER_DAY;
}

const TZTypeOffset& OlsonTimeZone::OffsetsAt(int32_t transition_index) const {
  const auto type = transition_index >= 0 ? data.type_map[transition_index] : 0;
  return data.type_offsets[type];
}

void OlsonTimeZone::GetHistoricalOffset(int64_t millis, bool local,
                                        LocalOption non_existing,
                                        LocalOption duplicated,
                                        int32_t& raw_offset,
                                        int32_t& dst_offset) const {
  // the maximum absolute offset of a zone, used as a safety margin when
  // scanning the transitions
  static constexpr int64_t MAX_OFFSET_SECONDS = 86400;

  const auto transition_count = int32_t(data.transition_count);
  int32_t transition_index = -1;
  if (transition_count > 0) {
    const auto sec = FloorDiv::Divide(millis, MILLIS_PER_SECOND);
    if (local || sec >= data.transitions[0]) {
      // searching backwards is the fastest approach, since most lookups are at
      // or near the end
      for (transition_index = transition_count - 1; transition_index >= 0;
           transition_index--) {
        auto transition = data.transitions[transition_index];

        if (local && sec >= transition - MAX_OFFSET_SECONDS) {
          const auto& before = OffsetsAt(transition_index - 1);
          const auto& after = OffsetsAt(transition_index);
          const auto offset_before = before.raw_offset + before.dst_offset;
          const auto offset_after = after.raw_offset + after.dst_offset;

          if (offset_after - offset_before >= 0) {
            // a positive transition creates a local time range that does not
            // exist
            transition += non_existing == LocalOption::LATTER ? offset_before
                                                              : offset_after;
          } else {
            // a negative transition creates a local time range that occurs
            // twice
            transition +=
              duplicated == LocalOption::FORMER ? offset_before : offset_after;
          }
        }
        if (sec >= transition) {
          break;
        }
      }
    }
  }
  const auto& offsets = OffsetsAt(transition_index);
  raw_offset = offsets.raw_offset * int32_t(MILLIS_PER_SECOND);
  dst_offset = offsets.dst_offset * int32_t(MILLIS_PER_SECOND);
}

void OlsonTimeZone::GetOffset(int64_t millis, int32_t& raw_offset,
                              int32_t& dst_offset) const {
  if (final_zone && millis >= final_start_millis) {
    final_zone->GetOffset(millis, raw_offset, dst_offset);
  } else {
    GetHistoricalOffset(millis, false, LocalOption::FORMER, LocalOption::LATTER,
                        raw_offset, dst_offset);
  }
}

void OlsonTimeZone::GetOffsetFromLocal(int64_t millis, LocalOption non_existing,
                                       LocalOption duplicated,
                                       int32_t& raw_offset,
                                       int32_t& dst_offset) const {
  if (final_zone && millis >= final_start_millis) {
    final_zone->GetOffsetFromLocal(millis, non_existing, duplicated, raw_offset,
                                   dst_offset);
  } else {
    GetHistoricalOffset(millis, true, non_existing, duplicated, raw_offset,
                        dst_offset);
  }
}

bool OlsonTimeZone::GetNextTransition(int64_t millis, bool inclusive,
                                      TimeZoneTransition& transition) const {
  const auto final_start =
    final_zone ? final_start_millis : std::numeric_limits<int64_t>::max();
  const auto begin = data.transitions;
  const auto end = data.transitions + data.transition_count;
  auto next = std::partition_point(begin, end, [&](int64_t seconds) {
    const auto time = seconds * MILLIS_PER_SECOND;
    return inclusive ? time < millis : time <= millis;
  });
  for (; next != end; ++next) {
    const auto time = *next * MILLIS_PER_SECOND;
    if (time >= final_start) {
      break;
    }
    const auto index = int32_t(next - begin);
    const auto& before = OffsetsAt(index - 1);
    const auto& after = OffsetsAt(index);
    if (before.raw_offset != after.raw_offset ||
        before.dst_offset != after.dst_offset) {
      transition = {time, after.raw_offset * int32_t(MILLIS_PER_SECOND),
                    after.dst_offset * int32_t(MILLIS_PER_SECOND)};
      return true;
    }
  }
  if (!final_zone) {
    return false;
  }
  if (millis < final_start_millis ||
      (inclusive && millis == final_start_millis)) {
    int32_t raw_before, dst_before;
    GetHistoricalOffset(final_start_millis - 1, false, LocalOption::FORMER,
                        LocalOption::LATTER, raw_before, dst_before);
    int32_t raw_after, dst_after;
    final_zone->GetOffset(final_start_millis, raw_after, dst_after);
    if (raw_before != raw_after || dst_before != dst_after) {
      transition = {final_start_millis, raw_after, dst_after};
      return true;
    }
  }
  return final_zone->GetNextTransition(std::max(millis, final_start_millis),
                                       inclusive && millis > final_start_millis,
                                       transition);
}

std::unique_ptr<TimeZone> OlsonTimeZone::Copy() const {
  return std::make_unique<OlsonTimeZone>(id, data);
}

//===--------------------------------------------------------------------===//
// Lookup
//===--------------------------------------------------------------------===//
//! Finds the entry of a zone in the (lexicographically sorted) zone table, or
//! nullptr
static const TZZone* FindZone(std::string_view id) {
  const auto& tz = GetTZData();
  idx_t lower = 0;
  idx_t upper = tz.zone_count;
  while (lower < upper) {
    const auto middle = (lower + upper) / 2;
    const auto comparison = id.compare(tz.zones[middle].name);
    if (comparison == 0) {
      return tz.zones + middle;
    } else if (comparison < 0) {
      upper = middle;
    } else {
      lower = middle + 1;
    }
  }
  return nullptr;
}

//! Parses an identifier that ends in an offset, such as UTC+3 or
//! <+03:30>-03:30, returning false if it is not one. As in POSIX, a positive
//! offset is west of Greenwich.
static bool TryParseCustomOffset(std::string_view id, int32_t& offset) {
  // the maximum offset that can be expressed is 23:59:59
  static constexpr int32_t MAX_HOUR = 23;
  static constexpr int32_t MAX_MINUTE = 59;
  static constexpr int32_t MAX_SECOND = 59;

  idx_t pos;
  if (id.starts_with('<')) {
    pos = id.find('>');
    if (pos == std::string_view::npos) {
      return false;
    }
    ++pos;
  } else {
    pos = absl::c_find_if_not(id, absl::ascii_isalpha) - id.begin();
  }
  if (pos + 1 >= id.size() || (id[pos] != '+' && id[pos] != '-')) {
    return false;
  }
  const int32_t sign = id[pos++] == '+' ? -1 : 1;

  //! Reads a run of digits, returning the value and the number of digits read
  auto read_number = [&](idx_t& pos, int32_t& result) {
    const auto start = pos;
    result = 0;
    while (pos < id.size() && absl::ascii_isdigit(id[pos])) {
      result = result * 10 + (id[pos] - '0');
      ++pos;
      if (pos - start > 6) {
        return idx_t(0);
      }
    }
    return pos - start;
  };

  int32_t hour = 0;
  int32_t minute = 0;
  int32_t second = 0;
  auto digits = read_number(pos, hour);
  if (pos == id.size()) {
    // the digits encode H, HH, Hmm, HHmm, Hmmss or HHmmss
    switch (digits) {
      case 1:
      case 2:
        break;
      case 3:
        if (hour < 100) {
          break;
        }
        [[fallthrough]];
      case 4:
        minute = hour % 100;
        hour /= 100;
        break;
      case 5:
      case 6:
        second = hour % 100;
        minute = (hour / 100) % 100;
        hour /= 10000;
        break;
      default:
        return false;
    }
  } else {
    // the remainder is [H]H:mm[:ss]
    if (digits < 1 || digits > 2 || id[pos] != ':') {
      return false;
    }
    ++pos;
    if (read_number(pos, minute) != 2) {
      return false;
    }
    if (pos < id.size()) {
      if (id[pos] != ':') {
        return false;
      }
      ++pos;
      if (read_number(pos, second) != 2 || pos < id.size()) {
        return false;
      }
    }
  }
  if (hour > MAX_HOUR || minute > MAX_MINUTE || second > MAX_SECOND) {
    return false;
  }
  offset =
    sign * ((hour * 60 + minute) * 60 + second) * int32_t(MILLIS_PER_SECOND);
  return true;
}

std::unique_ptr<TimeZone> TimeZone::TryCreate(std::string_view id) {
  const auto zone = FindZone(id);
  if (zone) {
    return std::make_unique<OlsonTimeZone>(
      std::string(id), GetTZData().zone_data[zone->data_index]);
  }
  int32_t offset;
  if (TryParseCustomOffset(id, offset)) {
    return std::make_unique<SimpleTimeZone>(std::string(id), offset);
  }
  return nullptr;
}

std::optional<int32_t> TimeZone::FixedOffset(std::string_view id) {
  int32_t millis;
  if (FindZone(id) || !TryParseCustomOffset(id, millis)) {
    return std::nullopt;
  }
  return millis / int32_t(MILLIS_PER_SECOND);
}

std::string TimeZone::FixedOffsetId(int32_t seconds) {
  const auto offset = Time::UTCOffsetText(seconds);
  return absl::StrCat("<", offset, ">", offset.starts_with('-') ? "+" : "-",
                      std::string_view{offset}.substr(1));
}

const std::vector<std::string>& TimeZone::GetAvailableIds() {
  static const auto IDS = [] {
    std::vector<std::string> result;
    const auto& tz = GetTZData();
    for (idx_t i = 0; i < tz.zone_count; i++) {
      // Etc/Unknown is the placeholder for an unidentified zone, so it is not
      // listed even though it can be looked up
      if (std::string_view{tz.zones[i].name} == "Etc/Unknown") {
        continue;
      }
      result.emplace_back(tz.zones[i].name);
    }
    return result;
  }();
  return IDS;
}

std::vector<std::string> TimeZone::GetEquivalentIds(const std::string& id) {
  std::vector<std::string> result;
  const auto zone = FindZone(id);
  if (!zone) {
    return result;
  }
  const auto& tz = GetTZData();
  const auto& data = tz.zone_data[zone->data_index];
  irs::containers::ReserveMore(result, data.link_count);
  for (idx_t i = 0; i < data.link_count; i++) {
    result.emplace_back(tz.zones[data.links[i]].name);
  }
  return result;
}

#ifdef _WIN32
//! The zone that a Windows time zone name maps to, preferring the region of the
//! host
static std::unique_ptr<TimeZone> TryCreateFromWindowsName(
  const std::string& name, const std::string& region) {
  const TZWindowsZone* fallback = nullptr;
  const auto& tz = GetTZData();
  for (idx_t i = 0; i < tz.windows_zone_count; i++) {
    const auto& entry = tz.windows_zones[i];
    if (name != entry.windows_name) {
      continue;
    }
    if (region == entry.region) {
      return TimeZone::TryCreate(entry.zone);
    }
    if (std::string_view{entry.region} == "001") {
      fallback = &entry;
    }
  }
  return fallback ? TimeZone::TryCreate(fallback->zone) : nullptr;
}

//! The time zone of the host on Windows, which names its zones differently
static std::unique_ptr<TimeZone> TryCreateWindowsDefault() {
  DYNAMIC_TIME_ZONE_INFORMATION info;
  memset(&info, 0, sizeof(info));
  SYSTEMTIME zeroed;
  memset(&zeroed, 0, sizeof(zeroed));
  if (GetDynamicTimeZoneInformation(&info) == TIME_ZONE_ID_INVALID) {
    return nullptr;
  }

  // daylight savings time has been switched off, which leaves a fixed offset.
  // This is how the control panel itself decides that the setting is off.
  if (info.DynamicDaylightTimeDisabled != 0 &&
      memcmp(&info.StandardDate, &info.DaylightDate,
             sizeof(info.StandardDate)) == 0 &&
      ((info.TimeZoneKeyName[0] != L'\0' &&
        memcmp(&info.StandardDate, &zeroed, sizeof(zeroed)) == 0) ||
       (info.TimeZoneKeyName[0] == L'\0' &&
        memcmp(&info.StandardDate, &zeroed, sizeof(zeroed)) != 0))) {
    const auto offset_minutes = info.Bias;
    if (offset_minutes == 0) {
      return TimeZone::TryCreate("Etc/UTC");
    }
    // the bias already follows the sign convention of the Etc zones, so it is
    // not negated
    if (offset_minutes % 60 == 0) {
      auto result = TimeZone::TryCreate(absl::StrCat(
        "Etc/GMT", offset_minutes > 0 ? "+" : "", offset_minutes / 60));
      if (result) {
        return result;
      }
    }
  }

  if (info.TimeZoneKeyName[0] == L'\0') {
    return nullptr;
  }
  // the key name holds invariant characters only, so it converts directly
  std::string name;
  for (idx_t i = 0; i < sizeof(info.TimeZoneKeyName) / sizeof(WCHAR) &&
                    info.TimeZoneKeyName[i];
       i++) {
    name += char(info.TimeZoneKeyName[i]);
  }

  // a Windows zone can cover several regions, which each have their own zone
  std::string region;
  wchar_t region_code[3] = {};
  const auto length =
    GetGeoInfoW(GetUserGeoID(GEOCLASS_NATION), GEO_ISO2, region_code,
                sizeof(region_code) / sizeof(wchar_t), 0);
  if (length != 0) {
    for (idx_t i = 0; i < 2 && region_code[i]; i++) {
      region += char(region_code[i]);
    }
  }
  return TryCreateFromWindowsName(name, region);
}
#endif

std::unique_ptr<TimeZone> TimeZone::TryCreateDefault() {
  // an explicitly configured zone takes priority over the host configuration
  const auto tz_env = std::getenv("TZ");
  if (tz_env) {
    std::string tz_id(tz_env);
    // the zone can be prefixed with a colon to force it to be interpreted as a
    // name
    if (!tz_id.empty() && tz_id[0] == ':') {
      tz_id = tz_id.substr(1);
    }
    auto result = TryCreate(tz_id);
    if (result) {
      return result;
    }
  }
#ifdef _WIN32
  auto windows_zone = TryCreateWindowsDefault();
  if (windows_zone) {
    return windows_zone;
  }
#else
  // the host zone is the zone info file that /etc/localtime points at
  char buffer[PATH_MAX];
  const auto length = readlink("/etc/localtime", buffer, sizeof(buffer) - 1);
  if (length > 0) {
    std::string path(buffer, idx_t(length));
    const auto pos = path.find("zoneinfo/");
    if (pos != std::string::npos) {
      auto result = TryCreate(path.substr(pos + 9));
      if (result) {
        return result;
      }
    }
  }
#endif
  return nullptr;
}

}  // namespace datetime
}  // namespace duckdb
