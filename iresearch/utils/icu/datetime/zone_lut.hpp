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

#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {
namespace datetime {

class TimeZone;

}  // namespace datetime

struct ZoneDay {
  int64_t transition = 0;
  int32_t before = 0;
  int32_t after = 0;
};

struct ZonePeriod {
  bool Contains(int64_t micros) const noexcept {
    return micros >= begin && micros < end;
  }

  int64_t begin = 0;
  int64_t end = 0;
  int64_t offset = 0;
};

struct ZoneOffsets {
  int64_t min = 0;
  int64_t max = 0;
  int64_t step = 0;
  int64_t late_midnight = 0;
};

class ZoneLUT {
 public:
  static constexpr int64_t NO_TRANSITION = std::numeric_limits<int64_t>::max();
  static constexpr int64_t MULTIPLE_TRANSITIONS =
    std::numeric_limits<int64_t>::min();
  static inline const int64_t FIRST_ANNO_DOMINI =
    DateTrunc::FromDays(CivilToDays(1, 1)).value;

  explicit ZoneLUT(const datetime::TimeZone& tz);

  static std::shared_ptr<const ZoneLUT> Get(const datetime::TimeZone& tz);
  static std::shared_ptr<const ZoneLUT> Get(std::string& tz_name);
  //! The table that has no answer for any time
  static const ZoneLUT& Empty();

  bool IsValid() const { return valid; }

  bool HasFixedOffset() const { return fixed; }

  int64_t FixedOffset() const { return fixed_offset; }

  [[gnu::always_inline]] inline bool TryOffset(int64_t micros,
                                               int64_t& offset) const {
    if (fixed) {
      offset = fixed_offset;
      return micros >= offset_min_input && micros <= offset_max_input;
    }
    const auto day = InstantDay(micros);
    if (!day) {
      return false;
    }
    offset = Offset(*day, micros);
    return true;
  }

  [[gnu::always_inline]] inline bool TryResolve(int64_t wall,
                                                int64_t& instant) const {
    if (fixed) {
      if (wall < resolve_min_wall || wall > resolve_max_wall) {
        return false;
      }
      instant = wall - fixed_offset;
      return true;
    }
    const auto day = WallDay(wall);
    if (!day) {
      return false;
    }
    instant = Resolve(*day, wall);
    return true;
  }

  [[gnu::always_inline]] inline bool TryInstantDay(int64_t micros, int64_t& day,
                                                   int64_t& offset) const {
    if (fixed) {
      offset = fixed_offset;
      return micros >= offset_min_input && micros <= offset_max_input;
    }
    day = DayIndex(micros);
    const auto entry = Entry(instants, day);
    if (!entry) {
      return false;
    }
    offset = Offset(*entry, micros);
    return true;
  }

  [[gnu::always_inline]] inline bool TryDayStart(int64_t day,
                                                 int64_t& instant) const {
    if (fixed) {
      if (day < fixed_min_day || day > fixed_max_day) {
        return false;
      }
      instant = day * Interval::MICROS_PER_DAY - fixed_offset;
      return true;
    }
    const auto entry = Entry(walls, day - DateTruncTable::FIRST_DAY);
    if (!entry) {
      return false;
    }
    instant = Resolve(*entry, day * Interval::MICROS_PER_DAY);
    return true;
  }

  bool TryFirstInstant(int64_t wall, int64_t& instant) const {
    if (!TryResolve(wall, instant)) {
      return false;
    }
    if (!fixed) {
      const auto& day = *WallDay(wall);
      if (Offset(day, instant) != wall - instant) {
        instant = day.transition;
      }
    }
    return true;
  }

  int64_t HourBucketFirstDay() const { return hour_bucket_first_day; }
  int64_t MinuteBucketFirstDay() const { return minute_bucket_first_day; }
  int64_t DayBucketFirstDay() const { return day_bucket_first_day; }
  [[gnu::always_inline]] const ZoneDay& InstantEntry(int64_t day) const {
    return instants[UnsafeNumericCast<idx_t>(day)];
  }

  [[gnu::always_inline]] const ZoneDay& WallEntry(int64_t day) const {
    return walls[UnsafeNumericCast<idx_t>(day)];
  }

  static bool MidnightRepeats(const ZoneDay& entry, int64_t local_day);
  ZoneOffsets Offsets(int64_t first, int64_t last) const;
  bool TryCommonOffset(int64_t first, int64_t last, int64_t& offset) const;
  std::optional<ZonePeriod> PeriodAround(int64_t micros) const;
  bool TryLocal(const int64_t* instants, idx_t count, int64_t* local) const;
  bool OriginDaysSupported(int64_t origin_day, int64_t lo_day,
                           int64_t hi_day) const;

  [[gnu::always_inline]] const ZoneDay* InstantDay(int64_t micros) const {
    return Find(instants, micros);
  }

  [[gnu::always_inline]] const ZoneDay* WallDay(int64_t wall) const {
    return Find(walls, wall);
  }

  [[gnu::always_inline]] static int64_t Offset(const ZoneDay& day,
                                               int64_t micros) {
    return int64_t(micros >= day.transition ? day.after : day.before) *
           Interval::MICROS_PER_SEC;
  }

  [[gnu::always_inline]] static inline int64_t Resolve(const ZoneDay& day,
                                                       int64_t wall) {
    const int64_t after = wall - int64_t(day.after) * Interval::MICROS_PER_SEC;
    return after >= day.transition
             ? after
             : wall - int64_t(day.before) * Interval::MICROS_PER_SEC;
  }

 private:
  ZoneLUT() = default;

  [[gnu::always_inline]] static int64_t DayIndex(int64_t micros) {
    return DateTrunc::FloorDiv(micros, Interval::MICROS_PER_DAY) -
           DateTruncTable::FIRST_DAY;
  }

  [[gnu::always_inline]] static inline const ZoneDay* Entry(
    std::span<const ZoneDay> days, int64_t day) {
    if (day < 0 || day >= DateTruncTable::DAY_COUNT) {
      return nullptr;
    }
    const auto& entry = days[UnsafeNumericCast<idx_t>(day)];
    return entry.transition == MULTIPLE_TRANSITIONS ? nullptr : &entry;
  }

  [[gnu::always_inline]] static const ZoneDay* Find(
    std::span<const ZoneDay> days, int64_t micros) {
    return Entry(days, DayIndex(micros));
  }

  std::vector<ZoneDay> instants;
  std::vector<ZoneDay> walls;
  std::vector<ZoneDay> transitions;
  bool valid = true;
  bool fixed = false;
  int64_t fixed_offset = 0;
  int64_t offset_min_input = 0;
  int64_t offset_max_input = 0;
  int64_t resolve_min_wall = 0;
  int64_t resolve_max_wall = 0;
  int64_t fixed_min_day = 0;
  int64_t fixed_max_day = 0;
  int64_t hour_bucket_first_day = DateTruncTable::DAY_COUNT;
  int64_t minute_bucket_first_day = DateTruncTable::DAY_COUNT;
  int64_t day_bucket_first_day = DateTruncTable::DAY_COUNT;
  std::vector<int64_t> jump_days;
  std::vector<std::pair<int64_t, int32_t>> repeated_midnights;
};

}  // namespace duckdb
