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

#include "iresearch/common/operator/coarsen_timestamp.hpp"
#include "iresearch/common/operator/date_trunc_operators.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/icu/icu_zone_lut.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"

namespace duckdb {

struct ICUZoneCasts {
  static inline bool Try(const ZoneLUT& lut, timestamp_t naive,
                         timestamp_tz_t& result) {
    if (!naive.IsFinite()) {
      result = timestamp_tz_t(naive);
      return true;
    }
    return lut.TryResolve(naive.value, result.value);
  }

  static inline bool Try(const ZoneLUT& lut, timestamp_ns_t naive,
                         timestamp_tz_ns_t& result) {
    if (!naive.IsFinite()) {
      result = timestamp_tz_ns_t(naive);
      return true;
    }
    const auto nanos = naive.value % Interval::NANOS_PER_MICRO;
    timestamp_tz_t cast;
    if (!Try(lut, timestamp_t(naive.value / Interval::NANOS_PER_MICRO), cast)) {
      return false;
    }
    timestamp_ns_t ns;
    if (!Timestamp::TryFromTimestampNanos(timestamp_t(cast), nanos, ns)) {
      return false;
    }
    result = timestamp_tz_ns_t(ns);
    return true;
  }

  static inline bool Try(const ZoneLUT& lut, timestamp_tz_t instant,
                         timestamp_t& result) {
    if (!instant.IsFinite()) {
      result = timestamp_t(instant);
      return true;
    }
    int64_t offset = 0;
    if (!lut.TryOffset(instant.value, offset)) {
      return false;
    }
    result = timestamp_t(instant.value + offset);
    return true;
  }

  static inline bool Try(const ZoneLUT& lut, timestamp_tz_ns_t instant,
                         timestamp_ns_t& result) {
    if (!instant.IsFinite()) {
      result = timestamp_ns_t(instant);
      return true;
    }
    const auto nanos = instant.value % Interval::NANOS_PER_MICRO;
    timestamp_t cast;
    if (!Try(lut, timestamp_tz_t(instant.value / Interval::NANOS_PER_MICRO),
             cast)) {
      return false;
    }
    return Timestamp::TryFromTimestampNanos(
      cast, UnsafeNumericCast<int32_t>(nanos), result);
  }

  static inline bool Try(const ZoneLUT& lut, timestamp_tz_t instant,
                         dtime_tz_t& result) {
    int64_t offset = 0;
    if (!instant.IsFinite() || !lut.TryOffset(instant.value, offset)) {
      return false;
    }
    const int64_t offset_seconds = offset / Interval::MICROS_PER_SEC;
    if (offset_seconds < dtime_tz_t::MIN_OFFSET ||
        offset_seconds > dtime_tz_t::MAX_OFFSET) {
      return false;
    }
    const int64_t wall = instant.value + offset;
    result =
      dtime_tz_t(dtime_t(DateTrunc::FloorMod(wall, Interval::MICROS_PER_DAY)),
                 UnsafeNumericCast<int32_t>(offset_seconds));
    return true;
  }

  static inline bool Try(const ZoneLUT& lut, timestamp_tz_t instant,
                         date_t& result) {
    int64_t offset = 0;
    if (!instant.IsFinite() || !lut.TryOffset(instant.value, offset)) {
      return false;
    }
    result = date_t(UnsafeNumericCast<int32_t>(
      DateTrunc::FloorDiv(instant.value + offset, Interval::MICROS_PER_DAY)));
    return true;
  }

  template<typename SRC, typename DST>
  static inline bool Try(const ZoneLUT& lut, SRC input, DST& result) {
    return false;
  }

  template<typename DST>
  static constexpr bool IS_TIME =
    std::is_same<DST, dtime_t>::value || std::is_same<DST, dtime_ns_t>::value;

  template<typename SRC, typename DST>
  static inline DST Shift(int64_t value, int64_t shift) {
    using NAIVE = timestamp_base_t<SRC::PRECISION, false>;
    const NAIVE naive(value + shift);
    if constexpr (std::is_same<DST, dtime_ns_t>::value &&
                  std::is_same<NAIVE, timestamp_ns_t>::value) {
      return DST(DateTrunc::FloorMod(naive.value, Interval::NANOS_PER_DAY));
    } else if constexpr (IS_TIME<DST>) {
      const auto micros = DateTrunc::FloorMod(
        Shift<SRC, timestamp_t>(value, shift).value, Interval::MICROS_PER_DAY);
      return DST(micros * (DST::PRECISION / dtime_t::PRECISION));
    } else if constexpr (std::is_same<NAIVE, DST>::value) {
      return naive;
    } else if constexpr (DST::PRECISION > NAIVE::PRECISION) {
      return DST(naive.value * (DST::PRECISION / NAIVE::PRECISION));
    } else {
      return CoarsenTimestamp::Round<NAIVE, DST>(naive);
    }
  }

  template<typename SRC>
  static inline int64_t FixedShift(const ZoneLUT& lut) {
    return lut.FixedOffset() * (SRC::PRECISION / Interval::MICROS_PER_SEC);
  }

  template<typename SRC, typename DST>
  static bool FixedShiftFits(const ZoneLUT& lut, const BaseStatistics& stats) {
    if (!lut.HasFixedOffset() || !NumericStats::HasMinMax(stats)) {
      return false;
    }
    constexpr int64_t limit = [] {
      constexpr auto last = std::numeric_limits<int64_t>::max() - 1;
      if constexpr (IS_TIME<DST> || DST::PRECISION == SRC::PRECISION) {
        return last;
      } else if constexpr (DST::PRECISION > SRC::PRECISION) {
        return last / (DST::PRECISION / SRC::PRECISION);
      } else {
        return CoarsenTimestamp::kFarthest<SRC, DST>;
      }
    }();
    const auto shift = FixedShift<SRC>(lut);
    return NumericStats::GetMin<int64_t>(stats) >=
             -limit - std::min<int64_t>(shift, 0) &&
           NumericStats::GetMax<int64_t>(stats) <=
             limit - std::max<int64_t>(shift, 0);
  }

  template<typename SRC, typename DST>
  static std::unique_ptr<BaseStatistics> FixedShiftStatistics(
    const ZoneLUT& lut, const BaseStatistics& stats,
    const LogicalType& target) {
    if constexpr (IS_TIME<DST>) {
      return nullptr;
    } else {
      const auto shift = FixedShift<SRC>(lut);
      auto result = NumericStats::CreateEmpty(target);
      result.CopyBase(stats);
      NumericStats::SetMin(result,
                           Value::CreateValue(Shift<SRC, DST>(
                             NumericStats::GetMin<int64_t>(stats), shift)));
      NumericStats::SetMax(result,
                           Value::CreateValue(Shift<SRC, DST>(
                             NumericStats::GetMax<int64_t>(stats), shift)));
      return result.ToUnique();
    }
  }

  template<typename SRC, typename DST>
  static void FixedShiftCast(const ZoneLUT& lut, Vector& source, Vector& result,
                             idx_t count) {
    const auto shift = FixedShift<SRC>(lut);
    UnaryExecutor::Execute<SRC, DST>(source, result, count, [shift](SRC input) {
      return Shift<SRC, DST>(input.value, shift);
    });
  }

  template<typename SRC, typename DST, typename FALLBACK>
  static bool TryCast(const ZoneLUT* lut, Vector& source, Vector& result,
                      idx_t count, FALLBACK&& outside) {
    if (!lut) {
      return false;
    }
    UnaryExecutor::Execute<SRC, DST>(source, result, count, [&](SRC input) {
      DST converted;
      return Try(*lut, input, converted) ? converted : outside(input);
    });
    return true;
  }
};

}  // namespace duckdb
