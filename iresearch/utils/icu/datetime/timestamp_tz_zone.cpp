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

#include "iresearch/utils/icu/datetime/timestamp_tz_zone.hpp"

#include <algorithm>
#include <atomic>
#include <utility>

#include "iresearch/types/civil.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/tz_calendar.hpp"
#include "iresearch/utils/icu/datetime/zone_lut.hpp"

namespace duckdb {

static std::atomic<uint64_t> next_zone_id{1};

TimestampTzZone::TimestampTzZone(std::shared_ptr<const ZoneLUT> lut_p,
                                 std::shared_ptr<const TimeZone> time_zone_p,
                                 std::shared_ptr<const Calendar> calendar_p)
  : lut(std::move(lut_p)),
    time_zone(std::move(time_zone_p)),
    calendar(std::move(calendar_p)),
    id(next_zone_id.fetch_add(1, std::memory_order_relaxed)) {}

std::shared_ptr<const TimestampTzZone> TimestampTzZone::ForTimeZone(
  const TimeZone& time_zone) {
  auto lut = ZoneLUT::Get(time_zone);
  if (lut && lut->HasFixedOffset() && lut->FixedOffset() == 0) {
    return nullptr;
  }
  return std::make_shared<TimestampTzZone>(
    std::move(lut), std::shared_ptr<const TimeZone>(time_zone.Copy()), nullptr);
}

std::shared_ptr<const TimestampTzZone> TimestampTzZone::ForCalendar(
  const Calendar& calendar) {
  const auto& time_zone = calendar.GetTimeZone();
  if (calendar.IsGregorian()) {
    return ForTimeZone(time_zone);
  }
  return std::make_shared<TimestampTzZone>(
    ZoneLUT::Get(time_zone), std::shared_ptr<const TimeZone>(time_zone.Copy()),
    std::shared_ptr<const Calendar>(calendar.Copy()));
}

std::shared_ptr<const TimestampTzZone> TimestampTzZone::WithoutTable(
  const Calendar& calendar) {
  const bool gregorian = calendar.IsGregorian();
  return std::make_shared<TimestampTzZone>(
    nullptr, std::shared_ptr<const TimeZone>(calendar.GetTimeZone().Copy()),
    gregorian ? nullptr : std::shared_ptr<const Calendar>(calendar.Copy()));
}

int32_t TimestampTzZone::LocalFields(timestamp_tz_t instant,
                                     TimestampComponents& fields) const {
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
  return (ICUHelpers::ExtractField(cal, CAL_ZONE_OFFSET) +
          ICUHelpers::ExtractField(cal, CAL_DST_OFFSET)) /
         Interval::MSECS_PER_SEC;
}

int64_t TimestampTzZone::OffsetMicros(int64_t instant) const {
  int32_t raw = 0;
  int32_t dst = 0;
  time_zone->GetOffset(DateTrunc::FloorDiv(instant, Interval::MICROS_PER_MSEC),
                       raw, dst);
  return int64_t(raw + dst) * Interval::MICROS_PER_MSEC;
}

std::optional<int64_t> TimestampTzZone::CommonOffset(
  std::span<const int64_t> values) const {
  int64_t first = values.front();
  int64_t last = values.front();
  for (const auto value : values) {
    first = std::min(first, value);
    last = std::max(last, value);
  }
  int64_t offset = 0;
  if (!lut ||
      first < (CIVIL_FOUR_DIGIT_MIN_DAYS + 1) * Interval::MICROS_PER_DAY ||
      last >= CIVIL_FOUR_DIGIT_MAX_DAYS * Interval::MICROS_PER_DAY ||
      !lut->TryCommonOffset(first - Interval::MICROS_PER_DAY,
                            last + Interval::MICROS_PER_DAY, offset)) {
    return std::nullopt;
  }
  return offset;
}

bool TimestampTzZone::ToLocal(std::span<int64_t> instants,
                              int64_t* offsets) const {
  if (const auto offset = CommonOffset(instants)) {
    for (auto& instant : instants) {
      instant += *offset;
    }
    std::fill_n(offsets, instants.size(), *offset);
    return true;
  }
  for (size_t i = 0; i < instants.size(); ++i) {
    offsets[i] = timestamp_tz_t(instants[i]).IsFinite() ? Offset(instants[i])
                                                        : 0;
    instants[i] = static_cast<int64_t>(static_cast<uint64_t>(instants[i]) +
                                       static_cast<uint64_t>(offsets[i]));
  }
  return false;
}

void TimestampTzZone::ToInstants(std::span<int64_t> walls) const {
  if (const auto offset = CommonOffset(walls)) {
    for (auto& wall : walls) {
      wall -= *offset;
    }
    return;
  }
  for (auto& wall : walls) {
    [[maybe_unused]] const bool resolved = TryResolve(wall, wall);
    SDB_ASSERT(resolved);
  }
}

bool TimestampTzZone::TryResolveIn(const TimeZone& zone, int64_t wall,
                                   int64_t& instant) {
  int32_t raw = 0;
  int32_t dst = 0;
  zone.GetOffsetFromLocal(DateTrunc::FloorDiv(wall, Interval::MICROS_PER_MSEC),
                          raw, dst);
  return TrySubtractOperator::Operation(
           wall, int64_t(raw + dst) * Interval::MICROS_PER_MSEC, instant) &&
         timestamp_tz_t(instant).IsFinite();
}

bool TimestampTzZone::TryResolveMidnight(int64_t local_day,
                                         int64_t& instant) const {
  int64_t midnight = 0;
  return TryMultiplyOperator::Operation(local_day, Interval::MICROS_PER_DAY,
                                        midnight) &&
         TryResolveIn(*time_zone, midnight, instant);
}

}  // namespace duckdb
