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
#include <type_traits>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/coarsen_timestamp.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/operator/temporal_cast.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/icu/datetime/zone_lut_cache.hpp"
#include "iresearch/vector/executor/unary.hpp"

namespace duckdb {

struct ICUZoneCasts {
  //! A nanosecond moves by as much as the microsecond that it is in
  template<bool TIMEZONED, typename TRY_MICROS>
  static bool TryNanos(
    timestamp_base_t<Interval::NANOS_PER_SEC, TIMEZONED> input,
    timestamp_base_t<Interval::NANOS_PER_SEC, !TIMEZONED>& result,
    TRY_MICROS&& try_micros) {
    if (!input.IsFinite()) {
      result.value = input.value;
      return true;
    }
    const auto micros = DateTrunc::ToMicros(input);
    timestamp_base_t<Interval::MICROS_PER_SEC, !TIMEZONED> moved;
    return try_micros(micros, moved) &&
           TryAddOperator::Operation(
             input.value,
             (moved.value - micros.value) * Interval::NANOS_PER_MICRO,
             result.value) &&
           result.IsFinite();
  }

  static inline bool Try(const ZoneLUT& lut, timestamp_t naive,
                         timestamp_tz_t& result) {
    if (!naive.IsFinite()) {
      result = timestamp_tz_t(naive);
      return true;
    }
    return lut.TryResolve(naive.value, result.value);
  }

  template<bool TIMEZONED>
  static inline bool Try(
    const ZoneLUT& lut,
    timestamp_base_t<Interval::NANOS_PER_SEC, TIMEZONED> input,
    timestamp_base_t<Interval::NANOS_PER_SEC, !TIMEZONED>& result) {
    return TryNanos(input, result, [&](auto micros, auto& moved) {
      return Try(lut, micros, moved);
    });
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

  static inline bool Try(const ZoneLUT& lut, timestamp_tz_ns_t instant,
                         date_t& result) {
    return instant.IsFinite() && Try(lut, DateTrunc::ToMicros(instant), result);
  }

  static inline bool Try(const ZoneLUT& lut, timestamp_tz_ns_t instant,
                         dtime_tz_t& result) {
    return instant.IsFinite() &&
           Try(lut,
               CoarsenTimestamp::Round<timestamp_tz_ns_t, timestamp_tz_t>(
                 instant),
               result);
  }

  //! Where the types differ in more than the zone, the timestamp of the same
  //! precision on the other side of the zone comes in between
  template<typename SRC, typename DST>
  static inline bool TryTable(const ZoneLUT& lut, SRC input, DST& result) {
    if constexpr (requires { Try(lut, input, result); }) {
      return Try(lut, input, result);
    } else if constexpr (std::is_same_v<DST, dtime_tz_t>) {
      timestamp_tz_t instant;
      return TryTable(lut, input, instant) && Try(lut, instant, result);
    } else if constexpr (TemporalCast::IS_TIMESTAMP_WITH_ZONE<SRC>) {
      timestamp_base_t<SRC::PRECISION, false> local;
      return Try(lut, input, local) && TryCast::Operation(local, result);
    } else {
      timestamp_base_t<DST::PRECISION, false> local;
      return TryCast::Operation(input, local) && Try(lut, local, result);
    }
  }

  //! Converts with the table of the zone, and with 'outside' where that has no
  //! answer. It is called instead of inlined to keep the loop small
  template<typename SRC, typename DST, typename OUTSIDE>
  static void Execute(const ZoneLUT& lut, const Vector& source, Vector& result,
                      idx_t count, OUTSIDE&& outside) {
    UnaryExecutor::Execute<SRC, DST>(
      source, result, count,
      [&](SRC input) -> std::invoke_result_t<OUTSIDE&, SRC> {
        DST converted;
        if (TryTable(lut, input, converted)) [[likely]] {
          return converted;
        }
        [[clang::noinline]] return outside(input);
      });
  }

  template<typename SRC, typename DST>
  static inline DST Shift(int64_t value, int64_t shift) {
    using NAIVE = timestamp_base_t<SRC::PRECISION, false>;
    const NAIVE naive(value + shift);
    if constexpr (std::is_same<DST, dtime_ns_t>::value &&
                  std::is_same<NAIVE, timestamp_ns_t>::value) {
      return DST(DateTrunc::FloorMod(naive.value, Interval::NANOS_PER_DAY));
    } else if constexpr (TemporalCast::IS_TIME_WITHOUT_ZONE<DST>) {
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
      if constexpr (TemporalCast::IS_TIME_WITHOUT_ZONE<DST> ||
                    DST::PRECISION == SRC::PRECISION) {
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
    if constexpr (TemporalCast::IS_TIME_WITHOUT_ZONE<DST>) {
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
};

}  // namespace duckdb
