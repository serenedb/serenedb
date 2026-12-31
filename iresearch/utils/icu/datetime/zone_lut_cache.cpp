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

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <cstdlib>
#include <iterator>
#include <numeric>
#include <span>
#include <string>
#include <utility>

#include "iresearch/types/civil_days.hpp"
#include "iresearch/utils/containers/find_or_make.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/zone_lut.hpp"

namespace duckdb {
namespace {

constexpr int64_t MSECS_PER_DAY =
  Interval::MICROS_PER_DAY / Interval::MICROS_PER_MSEC;

bool OffsetSeconds(int32_t millis, int32_t& seconds) {
  seconds = millis / Interval::MSECS_PER_SEC;
  return seconds * Interval::MSECS_PER_SEC == millis;
}

int64_t DayOf(int64_t micros) {
  return DateTrunc::FloorDiv(micros, Interval::MICROS_PER_DAY) -
         DateTruncTable::FIRST_DAY;
}

void Fill(std::span<ZoneDay> days, int64_t& next, int64_t end, int32_t offset) {
  const auto limit = std::min<int64_t>(end, DateTruncTable::DAY_COUNT);
  for (; next < limit; next++) {
    days[UnsafeNumericCast<idx_t>(next)] = {ZoneLUT::NO_TRANSITION, offset,
                                            offset};
  }
}

void Attach(std::span<ZoneDay> days, int64_t& next, int64_t first, int64_t last,
            const ZoneDay& transition) {
  Fill(days, next, first, transition.before);
  for (auto day = std::max<int64_t>(first, 0);
       day <= last && day < DateTruncTable::DAY_COUNT; day++) {
    auto& entry = days[UnsafeNumericCast<idx_t>(day)];
    if (day < next) {
      entry.transition = ZoneLUT::MULTIPLE_TRANSITIONS;
    } else {
      entry = transition;
    }
  }
  next = std::max<int64_t>(
    next, std::min<int64_t>(last + 1, DateTruncTable::DAY_COUNT));
}

bool IsBefore(int64_t instant, const ZoneDay& day) {
  return instant < day.transition;
}

}  // namespace

ZoneLUT::ZoneLUT(const TimeZone& tz) {
  int32_t raw_offset = 0;
  int32_t dst_offset = 0;
  datetime::TimeZoneTransition transition;
  if (!tz.GetNextTransition(std::numeric_limits<int64_t>::min(), true,
                            transition)) {
    tz.GetOffset(0, raw_offset, dst_offset);
    fixed = true;
    fixed_offset = int64_t(raw_offset + dst_offset) * Interval::MICROS_PER_MSEC;
    const auto limit = std::numeric_limits<int64_t>::max() - 1;
    offset_min_input = -limit - std::min<int64_t>(fixed_offset, 0);
    offset_max_input = limit - std::max<int64_t>(fixed_offset, 0);
    resolve_min_wall = -limit + std::max<int64_t>(fixed_offset, 0);
    resolve_max_wall = limit + std::min<int64_t>(fixed_offset, 0);
    fixed_min_day =
      -DateTrunc::FloorDiv(-resolve_min_wall, Interval::MICROS_PER_DAY);
    fixed_max_day =
      DateTrunc::FloorDiv(resolve_max_wall, Interval::MICROS_PER_DAY);
    hour_bucket_first_day = fixed_offset % Interval::MICROS_PER_HOUR == 0
                              ? 0
                              : DateTruncTable::DAY_COUNT;
    minute_bucket_first_day = fixed_offset % Interval::MICROS_PER_MINUTE == 0
                                ? 0
                                : DateTruncTable::DAY_COUNT;
    day_bucket_first_day = 0;
    return;
  }

  const int64_t end_ms =
    (int64_t(DateTruncTable::FIRST_DAY) + DateTruncTable::DAY_COUNT + 2) *
    MSECS_PER_DAY;
  int64_t base = transition.time - 1;
  tz.GetOffset(base, raw_offset, dst_offset);
  int32_t current = 0;
  if (!OffsetSeconds(raw_offset + dst_offset, current)) {
    valid = false;
    return;
  }

  instants.resize(UnsafeNumericCast<idx_t>(DateTruncTable::DAY_COUNT));
  walls.resize(UnsafeNumericCast<idx_t>(DateTruncTable::DAY_COUNT));
  int64_t next_instant = 0;
  int64_t next_wall = 0;
  while (tz.GetNextTransition(base, false, transition)) {
    const auto millis = transition.time;
    if (millis >= end_ms) {
      break;
    }
    int32_t after = 0;
    if (!OffsetSeconds(transition.raw_offset + transition.dst_offset, after)) {
      valid = false;
      return;
    }
    const int64_t micros = millis * Interval::MICROS_PER_MSEC;
    const ZoneDay day{micros, current, after};
    transitions.push_back(day);
    const auto instant_day = DayOf(micros);
    Attach(instants, next_instant, instant_day, instant_day, day);
    const auto wall_before =
      DayOf(micros + int64_t(current) * Interval::MICROS_PER_SEC);
    const auto wall_after =
      DayOf(micros + int64_t(after) * Interval::MICROS_PER_SEC);
    Attach(walls, next_wall, std::min(wall_before, wall_after),
           std::max(wall_before, wall_after), day);
    current = after;
    base = millis;
  }
  Fill(instants, next_instant, DateTruncTable::DAY_COUNT, current);
  Fill(walls, next_wall, DateTruncTable::DAY_COUNT, current);
  hour_bucket_first_day = 0;
  minute_bucket_first_day = 0;
  day_bucket_first_day = 0;
  for (int64_t day = 0; day < DateTruncTable::DAY_COUNT; day++) {
    const auto& entry = instants[UnsafeNumericCast<idx_t>(day)];
    const auto& wall = walls[UnsafeNumericCast<idx_t>(day)];
    const bool multiple = entry.transition == MULTIPLE_TRANSITIONS ||
                          wall.transition == MULTIPLE_TRANSITIONS;
    const bool whole_hours =
      entry.before % Interval::SECS_PER_HOUR == 0 &&
      entry.after % Interval::SECS_PER_HOUR == 0 &&
      (entry.transition == NO_TRANSITION ||
       entry.transition % Interval::MICROS_PER_HOUR == 0);
    const bool whole_minutes = entry.before % Interval::SECS_PER_MINUTE == 0 &&
                               entry.after % Interval::SECS_PER_MINUTE == 0;
    if (multiple) {
      day_bucket_first_day = day + 1;
    }
    if (multiple || !whole_hours) {
      hour_bucket_first_day = day + 1;
    }
    if (multiple || !whole_minutes) {
      minute_bucket_first_day = day + 1;
    }
    if (multiple || (wall.transition != NO_TRANSITION &&
                     std::abs(int64_t(wall.before) - int64_t(wall.after)) >=
                       Interval::SECS_PER_DAY)) {
      jump_days.push_back(day);
    } else if (MidnightRepeats(wall, day + DateTruncTable::FIRST_DAY)) {
      repeated_midnights.emplace_back(day, wall.after);
    }
  }
}

bool ZoneLUT::MidnightRepeats(const ZoneDay& entry, int64_t local_day) {
  if (entry.transition == NO_TRANSITION ||
      entry.transition == MULTIPLE_TRANSITIONS || entry.before <= entry.after) {
    return false;
  }
  const int64_t midnight = local_day * Interval::MICROS_PER_DAY;
  return midnight >=
           entry.transition + int64_t(entry.after) * Interval::MICROS_PER_SEC &&
         midnight <
           entry.transition + int64_t(entry.before) * Interval::MICROS_PER_SEC;
}

ZoneOffsets ZoneLUT::Offsets(int64_t first, int64_t last) const {
  if (fixed) {
    return {fixed_offset, fixed_offset, fixed_offset, 0};
  }
  auto next = absl::c_upper_bound(transitions, first, IsBefore);
  const auto end = absl::c_upper_bound(transitions, last, IsBefore);
  if (DayIndex(last) >= DateTruncTable::DAY_COUNT) {
    next = std::min(next, transitions.end() -
                            std::min<ptrdiff_t>(std::ssize(transitions), 2));
  }
  const auto offset =
    int64_t(next != transitions.end() ? next->before : instants.back().after) *
    Interval::MICROS_PER_SEC;
  ZoneOffsets result{offset, offset, offset, 0};
  for (; next != end; ++next) {
    const auto after = int64_t(next->after) * Interval::MICROS_PER_SEC;
    result.min = std::min(result.min, after);
    result.max = std::max(result.max, after);
    result.step = std::gcd(result.step, after);
    const auto past_midnight =
      DateTrunc::FloorMod(next->transition + after, Interval::MICROS_PER_DAY);
    if (past_midnight <=
        after - int64_t(next->before) * Interval::MICROS_PER_SEC) {
      result.late_midnight = std::max(result.late_midnight, past_midnight);
    }
  }
  return result;
}

bool ZoneLUT::TryCommonOffset(int64_t first, int64_t last,
                              int64_t& offset) const {
  int64_t last_offset = 0;
  if (!TryOffset(first, offset) || !TryOffset(last, last_offset) ||
      offset != last_offset) {
    return false;
  }
  const auto next = absl::c_upper_bound(transitions, first, IsBefore);
  return next == transitions.end() || next->transition > last;
}

std::optional<ZonePeriod> ZoneLUT::PeriodAround(int64_t micros) const {
  ZonePeriod period;
  if (!TryOffset(micros, period.offset)) {
    return std::nullopt;
  }
  if (fixed) {
    period.begin = offset_min_input;
    period.end = offset_max_input;
    return period;
  }
  constexpr auto kFirst =
    int64_t{DateTruncTable::FIRST_DAY} * Interval::MICROS_PER_DAY;
  constexpr auto kLast =
    kFirst + int64_t{DateTruncTable::DAY_COUNT} * Interval::MICROS_PER_DAY;
  const auto next = absl::c_upper_bound(transitions, micros, IsBefore);
  const auto before =
    next == transitions.begin() ? kFirst : std::prev(next)->transition;
  const auto after = next == transitions.end() ? kLast : next->transition;
  period.begin = before + Interval::MICROS_PER_DAY;
  period.end = after - Interval::MICROS_PER_DAY;
  return period;
}

bool ZoneLUT::TryLocal(const int64_t* IRS_RESTRICT instants, idx_t count,
                       int64_t* IRS_RESTRICT local) const {
  auto first = instants[0];
  auto last = instants[0];
  for (idx_t row = 0; row < count; row++) {
    first = std::min(first, instants[row]);
    last = std::max(last, instants[row]);
  }
  int64_t offset = 0;
  if (TryCommonOffset(first, last, offset)) {
    for (idx_t row = 0; row < count; row++) {
      local[row] = instants[row] + offset;
    }
    return true;
  }
  irs::civil::Words days;
  SDB_ASSERT(count <= irs::civil::kMaxRows);
  if (fixed || !irs::civil::LoadDays(instants, count, days.data())) {
    return false;
  }
  constexpr auto first_day = irs::civil::kEpochDay + DateTruncTable::FIRST_DAY;
  for (idx_t row = 0; row < count; row++) {
    const auto* const day =
      Entry(this->instants, static_cast<int32_t>(days[row] - first_day));
    if (!day) {
      return false;
    }
    local[row] = instants[row] + Offset(*day, instants[row]);
  }
  return true;
}

bool ZoneLUT::OriginDaysSupported(int64_t origin_day, int64_t lo_day,
                                  int64_t hi_day) const {
  if (fixed) {
    return true;
  }
  const auto origin_index = origin_day - DateTruncTable::FIRST_DAY;
  if (origin_index < 0 || origin_index >= DateTruncTable::DAY_COUNT) {
    return false;
  }
  int64_t origin_offset = 0;
  if (!TryOffset(Resolve(walls[UnsafeNumericCast<idx_t>(origin_index)],
                         origin_day * Interval::MICROS_PER_DAY),
                 origin_offset)) {
    return false;
  }
  const auto lo = std::min(std::min(lo_day, hi_day), origin_day) - 1 -
                  DateTruncTable::FIRST_DAY;
  const auto hi = std::max(std::max(lo_day, hi_day), origin_day) + 1 -
                  DateTruncTable::FIRST_DAY;
  auto jump = absl::c_lower_bound(jump_days, lo);
  if (jump != jump_days.end() && *jump <= hi) {
    return false;
  }
  auto repeated =
    absl::c_lower_bound(repeated_midnights, lo,
                        [](const std::pair<int64_t, int32_t>& entry,
                           int64_t day) { return entry.first < day; });
  for (; repeated != repeated_midnights.end() && repeated->first <= hi;
       repeated++) {
    if (int64_t(repeated->second) * Interval::MICROS_PER_SEC != origin_offset) {
      return false;
    }
  }
  return true;
}

const ZoneLUT& ZoneLUT::Empty() {
  static const ZoneLUT kEmpty = [] {
    ZoneLUT result;
    result.valid = false;
    result.fixed = true;
    result.offset_min_input = 1;
    result.resolve_min_wall = 1;
    result.fixed_min_day = 1;
    return result;
  }();
  return kEmpty;
}

std::shared_ptr<const ZoneLUT> ZoneLUT::Get(const TimeZone& tz) {
  struct CacheEntry {
    std::shared_ptr<const ZoneLUT> lut;
    uint64_t last_use = 0;
  };
  static constexpr idx_t CACHE_LIMIT = 16;
  static absl::Mutex lock;
  static irs::containers::FlatHashMap<std::string, CacheEntry> cache;
  static uint64_t clock = 0;

  const auto& key = tz.GetId();
  const auto build = [&] {
    auto lut = std::make_shared<const ZoneLUT>(tz);
    return std::pair{key,
                     CacheEntry{lut->IsValid() ? std::move(lut) : nullptr}};
  };

  absl::MutexLock guard(lock);
  const auto entry = irs::containers::FindOrMake(cache, key, build);
  entry->second.last_use = ++clock;
  auto lut = entry->second.lut;
  if (cache.size() > CACHE_LIMIT) {
    cache.erase(
      absl::c_min_element(cache, [](const auto& lhs, const auto& rhs) {
        return lhs.second.last_use < rhs.second.last_use;
      }));
  }
  return lut;
}

std::shared_ptr<const ZoneLUT> ZoneLUT::Get(std::string& tz_name) {
  std::string error;
  auto tz = ICUHelpers::GetTimeZone(tz_name, &error);
  return tz ? Get(*tz) : nullptr;
}

}  // namespace duckdb
