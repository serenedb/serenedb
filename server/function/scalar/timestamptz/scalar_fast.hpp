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

#include <optional>

#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/icu/datetime/zone_lut_cache.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/origin_day.hpp"
#include "server/function/scalar/timestamptz/time_bucket_fast.hpp"

namespace duckdb {

struct ICUScalarFast {
  static constexpr int64_t MAX_DAYS = 1000000;
  static constexpr int64_t MAX_MONTHS = 100000;

  static inline bool TryLocal(const ZoneLUT& lut, int64_t micros,
                              int64_t& offset, int64_t& local) {
    if (!lut.TryOffset(micros, offset)) {
      return false;
    }
    local = micros + offset;
    return true;
  }

  static inline bool Usable(const ICUDateFunc::BindData& info) {
    return info.lut && info.lut->IsValid();
  }

  static inline bool TryLocalDate(const ZoneLUT& lut, int64_t micros,
                                  int32_t& year, int32_t& month, int32_t& day,
                                  int64_t& time) {
    int64_t offset = 0;
    int64_t local = 0;
    if (!TryLocal(lut, micros, offset, local)) {
      return false;
    }
    int64_t days = 0;
    SplitCivilDays<CIVIL_MICROS_PER_DAY>(local, days, time);
    Date::Convert(date_t(static_cast<int32_t>(days)), year, month, day);
    return true;
  }

  static inline bool TryAddMonths(const ZoneLUT& lut, int64_t base,
                                  int64_t months, int64_t& result) {
    if (months == 0) {
      result = base;
      return true;
    }
    if (months < -MAX_MONTHS || months > MAX_MONTHS) {
      return false;
    }
    int32_t year, month, day_of_month;
    int64_t time = 0;
    if (!TryLocalDate(lut, base, year, month, day_of_month, time)) {
      return false;
    }
    const int64_t index = int64_t(year) * 12 + (month - 1) + months;
    const int64_t new_year = DateTrunc::FloorDiv<int64_t>(index, 12);
    const auto new_month = int32_t(index - new_year * 12) + 1;
    if (new_year < 1 || new_year > 9999) {
      return false;
    }
    const auto new_day = std::min<int32_t>(
      day_of_month, Date::MonthDays(int32_t(new_year), new_month));
    const auto start = Date::FromDate(int32_t(new_year), new_month, new_day);
    return lut.TryResolve(int64_t(start.days) * Interval::MICROS_PER_DAY + time,
                          result);
  }

  static inline bool TryAddDays(const ZoneLUT& lut, int64_t base, int64_t days,
                                int64_t& result) {
    if (days == 0) {
      result = base;
      return true;
    }
    if (days < -MAX_DAYS || days > MAX_DAYS) {
      return false;
    }
    return ICUTimeBucketFast::TryCalendarAddDays(lut, base, days, result);
  }

  static inline bool TryAddInterval(const ZoneLUT& lut, timestamp_tz_t ts,
                                    interval_t interval, int64_t& out) {
    if (!ts.IsFinite()) {
      out = ts.value;
      return true;
    }
    int64_t millis = ts.value / Interval::MICROS_PER_MSEC;
    int64_t micros = ts.value % Interval::MICROS_PER_MSEC;
    micros += interval.micros % Interval::MICROS_PER_MSEC;
    if (micros >= Interval::MICROS_PER_MSEC) {
      micros -= Interval::MICROS_PER_MSEC;
      ++millis;
    } else if (micros < 0) {
      micros += Interval::MICROS_PER_MSEC;
      --millis;
    }
    int64_t t = 0;
    if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
          millis, Interval::MICROS_PER_MSEC, t)) {
      return false;
    }
    const int64_t elapsed =
      (interval.micros / Interval::MICROS_PER_MSEC) * Interval::MICROS_PER_MSEC;
    const bool negative =
      interval.months < 0 || interval.days < 0 || interval.micros < 0;
    if (negative) {
      if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(t, elapsed,
                                                                t)) {
        return false;
      }
      if (!TryAddMonths(lut, t, interval.months, t) ||
          !TryAddDays(lut, t, interval.days, t)) {
        return false;
      }
    } else {
      if (!TryAddMonths(lut, t, interval.months, t) ||
          !TryAddDays(lut, t, interval.days, t)) {
        return false;
      }
      if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(t, elapsed,
                                                                t)) {
        return false;
      }
    }
    int64_t offset = 0;
    if (!lut.TryOffset(t, offset)) {
      return false;
    }
    out = t + micros;
    return true;
  }

  class Moment final {
   public:
    static std::optional<Moment> Of(const ZoneLUT& lut, int64_t micros) {
      const auto period = lut.PeriodAround(micros);
      if (!period) {
        return std::nullopt;
      }
      Moment moment;
      moment._micros = micros;
      moment._period = *period;
      int64_t days = 0;
      SplitCivilDays<CIVIL_MICROS_PER_DAY>(micros + period->offset, days,
                                           moment._time);
      int32_t year = 0;
      int32_t month = 0;
      Date::Convert(date_t(static_cast<int32_t>(days)), year, month,
                    moment._day);
      moment._month = int64_t{year} * 12 + month - 1;
      return moment;
    }

    [[gnu::always_inline]] bool TryAddWithinPeriod(interval_t interval,
                                                   int64_t& result) const {
      if (interval.months != 0 || !AddsFewDays(interval)) {
        return false;
      }
      const auto after = [&](int64_t micros) {
        return static_cast<int64_t>(static_cast<uint64_t>(micros) +
                                    static_cast<uint64_t>(interval.micros));
      };
      const auto by_days =
        _micros + int64_t{interval.days} * Interval::MICROS_PER_DAY;
      result = after(by_days);
      return _period.Contains(by_days) && _period.Contains(after(_micros)) &&
             _period.Contains(result);
    }

    bool TryAdd(const ZoneLUT& lut, interval_t interval,
                int64_t& result) const {
      const bool adds_time_last =
        interval.micros == 0 ||
        (interval.months >= 0 && interval.days >= 0 && interval.micros > 0);
      if (!adds_time_last || !AddsFewDays(interval) ||
          (interval.months != 0 && interval.days != 0)) {
        return TryAddInterval(lut, timestamp_tz_t{_micros}, interval, result);
      }
      if (interval.months == 0) {
        return ICUTimeBucketFast::TryCalendarAddDays(
                 lut, _micros, _period.offset, _time, interval.days, result) &&
               TryAddOperator::Operation(result, interval.micros, result);
      }
      const int64_t index = _month + interval.months;
      const auto year = DateTrunc::FloorDiv<int64_t>(index, 12);
      if (year < 1 || year > 9999) {
        return false;
      }
      const auto month = static_cast<int32_t>(index - year * 12) + 1;
      const auto day =
        std::min(_day, Date::MonthDays(static_cast<int32_t>(year), month));
      const auto date = Date::FromDate(static_cast<int32_t>(year), month, day);
      return lut.TryResolve(
               int64_t{date.days} * Interval::MICROS_PER_DAY + _time, result) &&
             TryAddOperator::Operation(result, interval.micros, result);
    }

   private:
    static bool AddsFewDays(interval_t interval) noexcept {
      return interval.days >= -MAX_DAYS && interval.days <= MAX_DAYS;
    }

    int64_t _micros = 0;
    int64_t _time = 0;
    int64_t _month = 0;
    int32_t _day = 0;
    ZonePeriod _period;
  };

  enum class Operation : uint8_t {
    ADD,
    SUBTRACT,
    AGE,
  };

  static inline bool TryComponents(const ZoneLUT& lut, int64_t micros,
                                   TimestampComponents& out) {
    int64_t offset = 0;
    int64_t local = 0;
    if (!TryLocal(lut, micros, offset, local)) {
      return false;
    }
    out = Timestamp::GetComponents(timestamp_t(local));
    return true;
  }

  static inline bool TryAge(const ZoneLUT& lut, timestamp_tz_t end,
                            timestamp_tz_t start, interval_t& out) {
    if (!end.IsFinite() || !start.IsFinite()) {
      return false;
    }
    TimestampComponents end_data, start_data;
    if (!TryComponents(lut, end.value, end_data) ||
        !TryComponents(lut, start.value, start_data)) {
      return false;
    }
    out = Interval::GetAge(end_data, start_data, start > end);
    return true;
  }

  template<typename TA, typename TB>
  struct IntervalArithmetic {
    template<typename FALLBACK>
    static bool Try(DataChunk&, Vector&, const ICUDateFunc::BindData&,
                    Operation, FALLBACK&&) {
      return false;
    }
  };

  template<typename A, typename B, typename R, typename ROW, typename FALLBACK>
  static bool ZonedBinary(DataChunk& args, Vector& result,
                          const ICUDateFunc::BindData& info, ROW&& row,
                          FALLBACK&& fallback) {
    if (!Usable(info)) {
      return false;
    }
    const auto& lut = *info.lut;
    BinaryExecutor::Execute<A, B, R>(
      args.data[0], args.data[1], result, args.size(), [&](A a, B b) {
        R out;
        return row(lut, a, b, out) ? out : fallback(a, b);
      });
    return true;
  }

  static inline void Components(date_t date, dtime_t time, int64_t offset,
                                int32_t (&data)[8]) {
    Date::Convert(date, data[0], data[1], data[2]);
    Time::Convert(time, data[3], data[4], data[5], data[6]);
    data[7] = int32_t(offset / Interval::MICROS_PER_SEC);
  }

  template<typename WRITE>
  static inline void Emit(Vector& result, idx_t length, string_t& out,
                          WRITE&& write) {
    out = StringVector::EmptyString(result, length);
    write(out.GetDataWriteable());
    out.Finalize();
  }

  template<typename T>
  static inline bool FormatRow(const ZoneLUT& lut, T input,
                               StrfTimeFormat& format, const char* tz_name,
                               Vector& result, string_t& out) {
    constexpr int64_t PER_MICRO =
      std::is_same_v<T, timestamp_tz_ns_t> ? Interval::NANOS_PER_MICRO : 1;
    int64_t offset = 0;
    if (!lut.TryOffset(DateTrunc::FloorDiv(input.value, PER_MICRO), offset)) {
      return false;
    }
    int64_t days = 0;
    int64_t time = 0;
    SplitCivilDays<CIVIL_MICROS_PER_DAY * PER_MICRO>(
      input.value, offset * PER_MICRO, days, time);
    const date_t date(static_cast<int32_t>(days));
    int32_t data[8];
    Components(date, dtime_t(time / PER_MICRO), offset, data);
    data[6] =
      data[6] * int32_t(Interval::NANOS_PER_MICRO) + int32_t(time % PER_MICRO);
    Emit(result, format.GetLength(date, data, tz_name), out, [&](char* target) {
      format.FormatStringNS(date, data, tz_name, target);
    });
    return true;
  }

  template<typename T, typename FALLBACK>
  static inline string_t FormatOrFallback(const ZoneLUT& lut, T input,
                                          StrfTimeFormat& format,
                                          const char* tz_name, Vector& result,
                                          FALLBACK&& fallback) {
    if (!input.IsFinite()) {
      return StringVector::AddString(result, Date::ToInfinity(input));
    }
    string_t out;
    if (FormatRow(lut, input, format, tz_name, result, out)) {
      return out;
    }
    return fallback();
  }

  template<typename T>
  static bool ZonedSource(const Vector& source) {
    const auto expected = std::is_same<T, timestamp_tz_ns_t>::value
                            ? LogicalTypeId::TIMESTAMP_TZ_NS
                            : LogicalTypeId::TIMESTAMP_TZ;
    return source.GetType().id() == expected;
  }

  template<typename T, typename FALLBACK>
  static bool TryStrftime(const ICUDateFunc::BindData& info,
                          const Vector& source, idx_t count,
                          StrfTimeFormat& format, const char* tz_name,
                          Vector& result, FALLBACK&& fallback) {
    if (!ZonedSource<T>(source) || !Usable(info)) {
      return false;
    }
    const auto& lut = *info.lut;
    UnaryExecutor::Execute<T, string_t>(source, result, count, [&](T input) {
      return FormatOrFallback(lut, input, format, tz_name, result,
                              [&] { return fallback(input); });
    });
    return true;
  }

  template<typename T, typename FALLBACK>
  static bool TryStrftimeDynamic(const ICUDateFunc::BindData& info,
                                 const Vector& source, const Vector& formats,
                                 idx_t count, const char* tz_name,
                                 Vector& result, FALLBACK&& fallback) {
    if (!ZonedSource<T>(source) || !Usable(info)) {
      return false;
    }
    const auto& lut = *info.lut;
    irs::containers::FlatHashMap<std::string, std::unique_ptr<StrfTimeFormat>>
      cache;
    string_t last_spec;
    optional_ptr<StrfTimeFormat> last_format;
    BinaryExecutor::Execute<T, string_t, string_t>(
      source, formats, result, count, [&](T input, string_t spec) {
        if (!input.IsFinite()) {
          return StringVector::AddString(result, Date::ToInfinity(input));
        }
        if (!last_format || spec != last_spec) {
          auto entry = cache.find(spec.AsView());
          if (entry == cache.end()) {
            auto key = spec.GetString();
            auto format = std::make_unique<StrfTimeFormat>();
            if (!StrTimeFormat::ParseFormatSpecifier(key, *format).empty()) {
              return fallback(input, spec);
            }
            entry = cache.emplace(std::move(key), std::move(format)).first;
          }
          last_spec = spec;
          last_format = entry->second.get();
        }
        return FormatOrFallback(lut, input, *last_format, tz_name, result,
                                [&] { return fallback(input, spec); });
      });
    return true;
  }
};

template<>
struct ICUScalarFast::IntervalArithmetic<timestamp_tz_t, timestamp_tz_t> {
  template<typename FALLBACK>
  static bool Try(DataChunk& args, Vector& result,
                  const ICUDateFunc::BindData& info, Operation operation,
                  FALLBACK&& fallback) {
    if (operation != Operation::AGE) {
      return false;
    }
    auto row = [&](const ZoneLUT& lut, timestamp_tz_t end, timestamp_tz_t start,
                   interval_t& out) { return TryAge(lut, end, start, out); };
    return ZonedBinary<timestamp_tz_t, timestamp_tz_t, interval_t>(
      args, result, info, row, fallback);
  }
};

template<>
struct ICUScalarFast::IntervalArithmetic<timestamp_tz_t, interval_t> {
  template<typename FALLBACK>
  static bool Try(DataChunk& args, Vector& result,
                  const ICUDateFunc::BindData& info, Operation operation,
                  FALLBACK&& fallback) {
    if (operation == Operation::AGE) {
      return false;
    }
    const bool negate = operation == Operation::SUBTRACT;
    auto row = [&](const ZoneLUT& lut, timestamp_tz_t ts, interval_t interval,
                   timestamp_tz_t& out) {
      int64_t value = 0;
      if (!TryAddInterval(
            lut, ts, negate ? Interval::Invert(interval) : interval, value)) {
        return false;
      }
      out = timestamp_tz_t(value);
      return true;
    };
    return ZonedBinary<timestamp_tz_t, interval_t, timestamp_tz_t>(
      args, result, info, row, fallback);
  }
};

template<>
struct ICUScalarFast::IntervalArithmetic<interval_t, timestamp_tz_t> {
  template<typename FALLBACK>
  static bool Try(DataChunk& args, Vector& result,
                  const ICUDateFunc::BindData& info, Operation operation,
                  FALLBACK&& fallback) {
    if (operation != Operation::ADD) {
      return false;
    }
    auto row = [&](const ZoneLUT& lut, interval_t interval, timestamp_tz_t ts,
                   timestamp_tz_t& out) {
      int64_t value = 0;
      if (!TryAddInterval(lut, ts, interval, value)) {
        return false;
      }
      out = timestamp_tz_t(value);
      return true;
    };
    return ZonedBinary<interval_t, timestamp_tz_t, timestamp_tz_t>(
      args, result, info, row, fallback);
  }
};

}  // namespace duckdb
