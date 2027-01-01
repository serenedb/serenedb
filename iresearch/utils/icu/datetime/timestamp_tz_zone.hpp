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

#include <cstdint>
#include <memory>
#include <optional>
#include <span>

#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/icu/datetime/calendar.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"
#include "iresearch/utils/icu/datetime/zone_lut.hpp"

namespace duckdb {

class TimestampTzZone {
 public:
  TimestampTzZone(std::shared_ptr<const ZoneLUT> lut,
                  std::shared_ptr<const datetime::TimeZone> time_zone,
                  std::shared_ptr<const datetime::Calendar> calendar);

  static std::shared_ptr<const TimestampTzZone> ForCalendar(
    const datetime::Calendar& calendar);
  static std::shared_ptr<const TimestampTzZone> ForTimeZone(
    const datetime::TimeZone& time_zone);
  static std::shared_ptr<const TimestampTzZone> WithoutTable(
    const datetime::Calendar& calendar);

  bool Gregorian() const { return !calendar; }
  int32_t LocalFields(timestamp_tz_t instant,
                      TimestampComponents& fields) const;

  int64_t Offset(int64_t instant) const {
    int64_t offset = 0;
    if (lut && lut->TryOffset(instant, offset)) {
      return offset;
    }
    return OffsetMicros(instant);
  }

<<<<<<< HEAD
  bool TryLocal(const timestamp_tz_t* instants, idx_t count,
                timestamp_t* local) const {
    return lut && lut->TryLocal(&instants->value, count, &local->value);
=======
  bool ToLocal(std::span<int64_t> instants, int64_t* offsets) const;
  void ToInstants(std::span<int64_t> walls) const;

  static bool TryResolveIn(const datetime::TimeZone& zone, int64_t wall,
                           int64_t& instant);

  bool TryResolve(int64_t wall, int64_t& instant) const {
    return (lut && lut->TryResolve(wall, instant)) ||
           TryResolveIn(*time_zone, wall, instant);
>>>>>>> origin/main
  }

  bool TryDayStart(int64_t local_day, int64_t& instant) const {
    return (lut && lut->TryDayStart(local_day, instant)) ||
           TryResolveMidnight(local_day, instant);
  }

 private:
  std::optional<int64_t> CommonOffset(std::span<const int64_t> values) const;
  int64_t OffsetMicros(int64_t instant) const;
  bool TryResolveMidnight(int64_t local_day, int64_t& instant) const;

  std::shared_ptr<const ZoneLUT> lut;
  std::shared_ptr<const datetime::TimeZone> time_zone;
  std::shared_ptr<const datetime::Calendar> calendar;
  uint64_t id;
};

}  // namespace duckdb
