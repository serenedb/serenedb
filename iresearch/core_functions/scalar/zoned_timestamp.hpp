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

#include <algorithm>
#include <array>
#include <optional>
#include <utility>

#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/date_trunc_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/types/civil_date.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/vector_operations/scalar_executor.hpp"
#include "iresearch/formats/value_text.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"

namespace duckdb {

struct LocalTimestamp {
  [[gnu::always_inline]] LocalTimestamp(int64_t instant, int64_t offset) {
    int64_t days;
    SplitCivilDays<CIVIL_MICROS_PER_DAY>(instant, offset, days, time.value);
    date = date_t(UnsafeNumericCast<int32_t>(days));
  }

  date_t date;
  dtime_t time;
};

class LocalRows {
 public:
  const timestamp_t* Load(const TimestampTzZone* zone,
                          const timestamp_tz_t* instants, idx_t count) {
    if (!zone) {
      return reinterpret_cast<const timestamp_t*>(instants);
    }
    return zone->TryLocal(instants, count, _rows.data()) ? _rows.data()
                                                         : nullptr;
  }

 private:
  std::array<timestamp_t, ScalarExecutor::BATCH_SIZE> _rows;
};

struct ZonedTimestamp : LocalTimestamp {
  [[gnu::always_inline]] ZonedTimestamp(timestamp_tz_t instant_p,
                                        const TimestampTzZone* zone)
    : ZonedTimestamp(instant_p.value,
                     zone ? zone->Offset(instant_p.value) : 0) {}

  [[gnu::always_inline]] ZonedTimestamp(int64_t instant_p, int64_t offset_p)
    : LocalTimestamp(instant_p, offset_p),
      instant(instant_p),
      offset(offset_p) {}

  operator date_t() const { return date; }

  int64_t PastUnitStart(int64_t micros) const {
    int64_t local = 0;
    if (!TryAddOperator::Operation(instant.value, offset, local)) [[unlikely]] {
      local = instant.value +
              (instant.value < 0 ? Interval::MICROS_PER_DAY
                                 : -Interval::MICROS_PER_DAY) +
              offset;
    }
    return DateTrunc::FloorMod(local, micros);
  }

  bool TryUnitStart(int64_t micros, int64_t& start) const {
    return TrySubtractOperator::Operation(instant.value, PastUnitStart(micros),
                                          start);
  }

  static bool TryDayStart(int64_t day, const TimestampTzZone* zone,
                          timestamp_tz_t& result) {
    return zone ? zone->TryDayStart(day, result.value)
                : TryMultiplyOperator::Operation(day, Interval::MICROS_PER_DAY,
                                                 result.value);
  }

  static timestamp_tz_t Instant(timestamp_tz_t instant) { return instant; }

  static timestamp_tz_t Instant(timestamp_tz_ns_t instant) {
    return timestamp_tz_t(
      DateTrunc::FloorDiv(instant.value, Interval::NANOS_PER_MICRO));
  }

  timestamp_t instant;
  int64_t offset;
};

struct LocalRange {
  LocalRange(int64_t first, int64_t last, const TimestampTzZone* zone)
    : LocalRange(Nearby(first, NextDay(first), zone),
                 Nearby(last, PreviousDay(last), zone)) {}

  template<typename T>
  static std::optional<LocalRange> TryGet(const BaseStatistics& instants,
                                          const TimestampTzZone* zone) {
    if (!NumericStats::HasMinMax(instants)) {
      return std::nullopt;
    }
    const auto min = NumericStats::GetMin<T>(instants);
    const auto max = NumericStats::GetMax<T>(instants);
    if (min > max || !min.IsFinite() || !max.IsFinite()) {
      return std::nullopt;
    }
    return LocalRange(ZonedTimestamp::Instant(min).value,
                      ZonedTimestamp::Instant(max).value, zone);
  }

  bool TryUnitStarts(int64_t micros, int64_t& min_start,
                     int64_t& max_start) const {
    int64_t other_min;
    int64_t other_max;
    if (!first.first.TryUnitStart(micros, min_start) ||
        !first.second.TryUnitStart(micros, other_min) ||
        !last.first.TryUnitStart(micros, max_start) ||
        !last.second.TryUnitStart(micros, other_max)) {
      return false;
    }
    min_start = std::min(min_start, other_min);
    max_start = std::max(max_start, other_max);
    return true;
  }

  LocalTimestamp min;
  LocalTimestamp max;

 private:
  using LocalTimes = std::pair<ZonedTimestamp, ZonedTimestamp>;

  LocalRange(LocalTimes first_p, LocalTimes last_p)
    : min(first_p.first), max(last_p.second), first(first_p), last(last_p) {}

  static LocalTimes Nearby(int64_t instant, int64_t other_day,
                           const TimestampTzZone* zone) {
    const auto offset = zone ? zone->Offset(instant) : 0;
    const auto other = zone ? zone->Offset(other_day) : 0;
    return {ZonedTimestamp(instant, std::min(offset, other)),
            ZonedTimestamp(instant, std::max(offset, other))};
  }

  static int64_t NextDay(int64_t instant) {
    return std::min(instant, std::numeric_limits<int64_t>::max() -
                               Interval::MICROS_PER_DAY) +
           Interval::MICROS_PER_DAY;
  }

  static int64_t PreviousDay(int64_t instant) {
    return std::max(instant, std::numeric_limits<int64_t>::min() +
                               Interval::MICROS_PER_DAY) -
           Interval::MICROS_PER_DAY;
  }

  LocalTimes first;
  LocalTimes last;
};

}  // namespace duckdb
