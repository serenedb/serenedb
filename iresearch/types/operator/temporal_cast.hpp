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

#include <string>
#include <string_view>
#include <type_traits>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/coarsen_timestamp.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

class TemporalCast {
 public:
  template<typename T>
  static constexpr bool IS_TIME_WITHOUT_ZONE = false;
  template<int64_t P>
  static constexpr bool IS_TIME_WITHOUT_ZONE<dtime_base_t<P>> = true;

  template<typename T>
  static constexpr bool IS_TIMESTAMP_WITHOUT_ZONE = false;
  template<int64_t P>
  static constexpr bool IS_TIMESTAMP_WITHOUT_ZONE<timestamp_base_t<P, false>> =
    true;

  template<typename T>
  static constexpr bool IS_TIME =
    IS_TIME_WITHOUT_ZONE<T> || std::is_same_v<T, dtime_tz_t>;

  template<typename T>
  static constexpr bool IS_TIMESTAMP = false;
  template<int64_t P, bool Z>
  static constexpr bool IS_TIMESTAMP<timestamp_base_t<P, Z>> = true;

  template<typename T>
  static constexpr bool IS_TIMESTAMP_WITH_ZONE =
    IS_TIMESTAMP<T> && !IS_TIMESTAMP_WITHOUT_ZONE<T>;

  template<typename SRC, typename DST>
  static consteval bool Exists() {
    constexpr bool same = std::is_same_v<SRC, DST>;
    if constexpr (IS_TIMESTAMP<SRC>) {
      return IS_TIMESTAMP<DST> || std::is_same_v<DST, dtime_tz_t> ||
             (IS_TIMESTAMP_WITHOUT_ZONE<SRC> &&
              (std::is_same_v<DST, date_t> || IS_TIME<DST>));
    } else if constexpr (std::is_same_v<SRC, date_t>) {
      return same || IS_TIMESTAMP_WITHOUT_ZONE<DST>;
    } else if constexpr (IS_TIME<SRC>) {
      return IS_TIME<DST> ||
             (std::is_same_v<SRC, dtime_t> && std::is_same_v<DST, interval_t>);
    } else if constexpr (std::is_same_v<SRC, interval_t>) {
      return same || std::is_same_v<DST, dtime_t>;
    } else {
      return false;
    }
  }

  template<typename SRC, typename DST>
  static constexpr bool COARSENS_TIMESTAMP = [] {
    if constexpr (IS_TIMESTAMP<SRC> && IS_TIMESTAMP<DST>) {
      return SRC::PRECISION > DST::PRECISION;
    } else {
      return false;
    }
  }();

  template<typename SRC, typename DST>
  static bool Try(SRC input, DST& result) {
    static_assert(Exists<SRC, DST>());
    if constexpr (std::is_same_v<SRC, DST>) {
      result = input;
      return true;
    } else if constexpr (COARSENS_TIMESTAMP<SRC, DST>) {
      return CoarsenTimestamp::Operation(input, result);
    } else if constexpr (IS_TIMESTAMP<SRC> && IS_TIMESTAMP<DST>) {
      if (SRC::PRECISION == DST::PRECISION || !input.IsFinite()) {
        result.value = input.value;
        return true;
      }
      return Refine(input, result);
    } else if constexpr (IS_TIMESTAMP<SRC> && std::is_same_v<DST, date_t>) {
      timestamp_t micros;
      if (!Try(input, micros)) {
        return false;
      }
      result = Timestamp::GetDate(micros);
      return true;
    } else if constexpr (IS_TIMESTAMP<SRC>) {
      if (!input.IsFinite()) {
        return false;
      }
      if constexpr (std::is_same_v<DST, dtime_ns_t> &&
                    SRC::PRECISION == dtime_ns_t::PRECISION) {
        result = Timestamp::GetTimeNs(input);
        return true;
      } else {
        timestamp_t micros;
        return Try(input, micros) && Try(Timestamp::GetTime(micros), result);
      }
    } else if constexpr (std::is_same_v<SRC, date_t>) {
      timestamp_t micros;
      if (input == date_t::infinity()) {
        micros = timestamp_t::infinity();
      } else if (input == date_t::ninfinity()) {
        micros = timestamp_t::ninfinity();
      } else if (!Timestamp::TryFromDatetime(input, dtime_t(0), micros)) {
        return false;
      }
      return Try(micros, result);
    } else if constexpr (std::is_same_v<SRC, interval_t>) {
      // The fractional-day portion; months/days are ignored and negatives wrap
      // forward (PG semantics: '-2 hours' becomes '22:00:00').
      auto micros = input.micros % Interval::MICROS_PER_DAY;
      if (micros < 0) {
        micros += Interval::MICROS_PER_DAY;
      }
      result = dtime_t(micros);
      return true;
    } else if constexpr (std::is_same_v<DST, interval_t>) {
      result = {.months = 0, .days = 0, .micros = input.value};
      return true;
    } else if constexpr (std::is_same_v<SRC, dtime_tz_t>) {
      return Try(input.time(), result);
    } else if constexpr (std::is_same_v<DST, dtime_tz_t>) {
      dtime_t micros;
      if (!Try(input, micros)) {
        return false;
      }
      result = dtime_tz_t(micros, 0);
      return true;
    } else if constexpr (SRC::PRECISION > DST::PRECISION) {
      result = CoarsenTimestamp::Round<SRC, DST>(input);
      return true;
    } else {
      return Refine(input, result);
    }
  }

  template<typename SRC, typename DST>
  static consteval std::string_view ErrorText() {
    if constexpr (std::is_same_v<DST, date_t>) {
      return "Could not convert Timestamp to DATE.";
    } else if constexpr (COARSENS_TIMESTAMP<SRC, DST>) {
      return CoarsenTimestamp::kOutOfRange;
    } else {
      return "Could not convert Timestamp to higher precision.";
    }
  }

  template<typename DST, typename SRC>
  static DST FromTimestamp(SRC input) {
    static_assert(IS_TIMESTAMP<SRC>);
    DST result;
    if (!Try(input, result)) [[unlikely]] {
      if (IS_TIME<DST> && !input.IsFinite()) {
        Timestamp::ThrowInfiniteTime(std::is_same_v<DST, dtime_ns_t> ? "TIME_NS"
                                                                     : "TIME");
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG((ErrorText<SRC, DST>())));
    }
    return result;
  }

 private:
  template<typename SRC, typename DST>
  static bool Refine(SRC input, DST& result) {
    return !__builtin_mul_overflow(input.value, DST::PRECISION / SRC::PRECISION,
                                   &result.value);
  }
};

}  // namespace duckdb
