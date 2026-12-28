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
#include <optional>

#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/timestamp.hpp"

namespace duckdb {

struct DateTruncTable {
  static constexpr int32_t FIRST_YEAR = 1900;
  static constexpr int32_t FIRST_DAY = -25567;
  static constexpr int32_t YEAR_COUNT = Date::YEAR_INTERVAL;
  static constexpr int32_t DAY_COUNT = Date::DAYS_PER_YEAR_INTERVAL;
  static constexpr int32_t MONTH_COUNT = YEAR_COUNT * Interval::MONTHS_PER_YEAR;

  DateTruncTable();

  static inline bool Contains(int64_t days) {
    return uint64_t(days - FIRST_DAY) < uint64_t(DAY_COUNT);
  }
  inline int32_t Month(int64_t days) const {
    return day_month[days - FIRST_DAY];
  }
  inline int64_t MonthStart(int32_t month) const { return month_start[month]; }

  uint16_t day_month[DAY_COUNT];
  int32_t month_start[MONTH_COUNT + 1];

  static const DateTruncTable INSTANCE;
};

struct DateTruncUnit {
  enum class Unit : uint8_t {
    MICROS,
    DAYS,
    MONTHS,
  };

  DateTruncUnit InMicros() const {
    if (unit != Unit::DAYS) {
      return *this;
    }
    return {Unit::MICROS, width * Interval::MICROS_PER_DAY,
            anchor * Interval::MICROS_PER_DAY};
  }

  Unit unit = Unit::MICROS;
  int64_t width = 1;
  int64_t anchor = 0;
};

struct DateTrunc {
  static constexpr int64_t EPOCH_MONDAY = -3;
  static constexpr int64_t EPOCH_MONTH =
    int64_t(Date::EPOCH_YEAR) * Interval::MONTHS_PER_YEAR;
  // Use 2000-01-03 00:00:00 (Monday) as origin when bucket_width is days,
  // hours, ... for TimescaleDB compatibility There are 10959 days between
  // 1970-01-01 and 2000-01-03
  static constexpr int64_t BUCKET_ORIGIN_MICROS =
    10959 * Interval::MICROS_PER_DAY;
  // Use 2000-01-01 as origin when bucket_width is months, years, ... for
  // TimescaleDB compatibility There are 360 months between 1970-01-01 and
  // 2000-01-01
  static constexpr int64_t BUCKET_ORIGIN_MONTHS = 360;
  static constexpr int64_t MAX_BUCKET_SHIFT = int64_t(1) << 60;

  static bool TryGetUnit(DatePartSpecifier part, DateTruncUnit& unit) {
    unit = DateTruncUnit();
    switch (part) {
      case DatePartSpecifier::MICROSECONDS:
        return true;
      case DatePartSpecifier::MILLISECONDS:
        unit.width = Interval::MICROS_PER_MSEC;
        return true;
      case DatePartSpecifier::SECOND:
      case DatePartSpecifier::EPOCH:
        unit.width = Interval::MICROS_PER_SEC;
        return true;
      case DatePartSpecifier::MINUTE:
        unit.width = Interval::MICROS_PER_MINUTE;
        return true;
      case DatePartSpecifier::HOUR:
        unit.width = Interval::MICROS_PER_HOUR;
        return true;
      case DatePartSpecifier::DAY:
      case DatePartSpecifier::DOW:
      case DatePartSpecifier::ISODOW:
      case DatePartSpecifier::DOY:
      case DatePartSpecifier::JULIAN_DAY:
        unit.unit = DateTruncUnit::Unit::DAYS;
        return true;
      case DatePartSpecifier::WEEK:
      case DatePartSpecifier::YEARWEEK:
        unit.unit = DateTruncUnit::Unit::DAYS;
        unit.width = Interval::DAYS_PER_WEEK;
        unit.anchor = EPOCH_MONDAY;
        return true;
      case DatePartSpecifier::MONTH:
        unit.unit = DateTruncUnit::Unit::MONTHS;
        return true;
      case DatePartSpecifier::QUARTER:
        unit.unit = DateTruncUnit::Unit::MONTHS;
        unit.width = Interval::MONTHS_PER_QUARTER;
        return true;
      case DatePartSpecifier::YEAR:
        unit.unit = DateTruncUnit::Unit::MONTHS;
        unit.width = Interval::MONTHS_PER_YEAR;
        return true;
      case DatePartSpecifier::DECADE:
        unit.unit = DateTruncUnit::Unit::MONTHS;
        unit.width = Interval::MONTHS_PER_DECADE;
        return true;
      case DatePartSpecifier::CENTURY:
        unit.unit = DateTruncUnit::Unit::MONTHS;
        unit.width = Interval::MONTHS_PER_CENTURY;
        unit.anchor = Interval::MONTHS_PER_YEAR;
        return true;
      case DatePartSpecifier::MILLENNIUM:
        unit.unit = DateTruncUnit::Unit::MONTHS;
        unit.width = Interval::MONTHS_PER_MILLENIUM;
        unit.anchor = Interval::MONTHS_PER_YEAR;
        return true;
      default:
        return false;
    }
  }

  static std::optional<DateTruncUnit> BucketUnit(interval_t width) {
    int64_t micros = 0;
    if (width.months == 0 && Interval::TryGetMicro(width, micros) &&
        micros > 0) {
      return DateTruncUnit{DateTruncUnit::Unit::MICROS, micros,
                           BUCKET_ORIGIN_MICROS % micros};
    }
    if (width.months > 0 && width.days == 0 && width.micros == 0) {
      return DateTruncUnit{DateTruncUnit::Unit::MONTHS, width.months,
                           EPOCH_MONTH + BUCKET_ORIGIN_MONTHS % width.months};
    }
    return std::nullopt;
  }

  static bool TryShift(DateTruncUnit& unit, interval_t offset) {
    int64_t shift = 0;
    if (unit.unit == DateTruncUnit::Unit::MONTHS || offset.months != 0 ||
        !Interval::TryGetMicro(offset, shift) || shift < -MAX_BUCKET_SHIFT ||
        shift > MAX_BUCKET_SHIFT) {
      return false;
    }
    unit.anchor += shift;
    return true;
  }

  static void SetOrigin(DateTruncUnit& unit, timestamp_t origin) {
    unit.anchor =
      unit.unit == DateTruncUnit::Unit::MONTHS
        ? EPOCH_MONTH + (MonthIndex(origin) - EPOCH_MONTH) % unit.width
        : origin.value % unit.width;
  }

  static bool CoversMinutes(DatePartSpecifier part) {
    DateTruncUnit unit;
    return part == DatePartSpecifier::ISOYEAR ||
           (TryGetUnit(part, unit) &&
            (unit.unit != DateTruncUnit::Unit::MICROS ||
             unit.width >= Interval::MICROS_PER_MINUTE));
  }

  template<typename T>
  static inline T FloorDiv(T value, T divisor) {
    return value / divisor - (value % divisor < 0);
  }

  template<typename T>
  static inline T FloorMod(T value, T divisor) {
    const T rest = value % divisor;
    return rest < 0 ? rest + divisor : rest;
  }

  static inline int32_t ToDays(date_t input) { return input.days; }

  static inline int32_t ToDays(timestamp_t input) {
    return UnsafeNumericCast<int32_t>(
      FloorDiv(input.value, Interval::MICROS_PER_DAY));
  }

  [[noreturn]] static void ThrowOutOfRange() {
    throw ConversionException("Date and time not in timestamp range");
  }

  static inline bool TryFromDays(int64_t days, timestamp_t& result) {
    return TryMultiplyOperator::Operation(days, Interval::MICROS_PER_DAY,
                                          result.value);
  }

  static inline timestamp_t FromDays(int64_t days) {
    timestamp_t result;
    if (!TryFromDays(days, result)) [[unlikely]] {
      ThrowOutOfRange();
    }
    return result;
  }

  static inline bool TryTruncFixed(timestamp_t input, int64_t interval_us,
                                   timestamp_t& result) {
    return TryMultiplyOperator::Operation(FloorDiv(input.value, interval_us),
                                          interval_us, result.value);
  }

  static inline bool TryTruncFixed(date_t input, int64_t, timestamp_t& result) {
    return TryFromDays(input.days, result);
  }

  template<typename T>
  static inline timestamp_t TruncFixed(T input, int64_t interval_us) {
    timestamp_t result;
    if (!TryTruncFixed(input, interval_us, result)) [[unlikely]] {
      ThrowOutOfRange();
    }
    return result;
  }

  template<typename OP, typename T>
  static inline bool TryTruncate(T input, timestamp_t& result) {
    if constexpr (requires { OP::MICROS; }) {
      return TryTruncFixed(input, OP::MICROS, result);
    } else {
      return TryFromDays(OP::Days(ToDays(input)), result);
    }
  }

  struct YearDay {
    int64_t year;
    int64_t year_start;
    int32_t doy;
    bool leap;
  };

  static inline YearDay ToYearDay(int32_t days) {
    int32_t cycle = 0;
    uint32_t n = static_cast<uint32_t>(days);
    if (n >= static_cast<uint32_t>(Date::DAYS_PER_YEAR_INTERVAL)) [[unlikely]] {
      cycle = FloorDiv(days, Date::DAYS_PER_YEAR_INTERVAL);
      n = UnsafeNumericCast<uint32_t>(days -
                                      cycle * Date::DAYS_PER_YEAR_INTERVAL);
    }
    uint32_t year_offset = n / 365;
    year_offset -=
      n < UnsafeNumericCast<uint32_t>(Date::CUMULATIVE_YEAR_DAYS[year_offset]);
    const int32_t year_start = Date::CUMULATIVE_YEAR_DAYS[year_offset];
    return {
      int64_t(cycle) * Date::YEAR_INTERVAL + year_offset + Date::EPOCH_YEAR,
      int64_t(cycle) * Date::DAYS_PER_YEAR_INTERVAL + year_start,
      UnsafeNumericCast<int32_t>(n) - year_start,
      Date::CUMULATIVE_YEAR_DAYS[year_offset + 1] - year_start == 366};
  }

  static inline int64_t YearStart(int64_t year) {
    const int64_t offset = year - Date::EPOCH_YEAR;
    const int64_t cycle = FloorDiv(offset, int64_t(Date::YEAR_INTERVAL));
    return cycle * Date::DAYS_PER_YEAR_INTERVAL +
           Date::CUMULATIVE_YEAR_DAYS[offset - cycle * Date::YEAR_INTERVAL];
  }

  static inline int32_t MonthOf(const YearDay& yd) {
    return (yd.leap ? Date::LEAP_MONTH_PER_DAY_OF_YEAR
                    : Date::MONTH_PER_DAY_OF_YEAR)[yd.doy];
  }

  static inline int64_t MonthStart(const YearDay& yd, int32_t month) {
    return yd.year_start + (yd.leap ? Date::CUMULATIVE_LEAP_DAYS
                                    : Date::CUMULATIVE_DAYS)[month - 1];
  }
  static inline bool TryTableMonthStart(int32_t days, int64_t months,
                                        int64_t& start) {
    if (!DateTruncTable::Contains(days)) {
      return false;
    }
    auto& table = DateTruncTable::INSTANCE;
    const int64_t month = table.Month(days);
    start =
      table.MonthStart(UnsafeNumericCast<int32_t>(month - month % months));
    return true;
  }

  static int64_t YearsStart(int32_t days, int64_t years, int64_t first_year) {
    return YearStart(
      FloorDiv(ToYearDay(days).year - first_year, years) * years + first_year);
  }

  static inline int64_t MonthIndex(int64_t days) {
    if (DateTruncTable::Contains(days)) {
      return int64_t(DateTruncTable::FIRST_YEAR) * Interval::MONTHS_PER_YEAR +
             DateTruncTable::INSTANCE.Month(days);
    }
    const auto yd = ToYearDay(UnsafeNumericCast<int32_t>(days));
    return yd.year * Interval::MONTHS_PER_YEAR + MonthOf(yd) - 1;
  }
  static inline int64_t MonthIndex(timestamp_t input) {
    return MonthIndex(int64_t(ToDays(input)));
  }
  static inline int64_t MonthIndexStartDays(int64_t months) {
    const auto year = FloorDiv(months, int64_t(Interval::MONTHS_PER_YEAR));
    const auto month = months - year * Interval::MONTHS_PER_YEAR;
    if (year < std::numeric_limits<int32_t>::min() ||
        year > std::numeric_limits<int32_t>::max()) [[unlikely]] {
      ThrowOutOfRange();
    }
    const bool leap = Date::IsLeapYear(UnsafeNumericCast<int32_t>(year));
    return YearStart(year) +
           (leap ? Date::CUMULATIVE_LEAP_DAYS : Date::CUMULATIVE_DAYS)[month];
  }
  static inline timestamp_t MonthIndexStart(int64_t months) {
    return FromDays(MonthIndexStartDays(months));
  }

  struct MillenniumOperator {
    static inline int64_t Days(int32_t days) {
      return YearsStart(days, 1000, 1);
    }

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return FromDays(Days(ToDays(input)));
    }
  };

  struct CenturyOperator {
    static inline int64_t Days(int32_t days) {
      constexpr int32_t year_1901 = DateTruncTable::FIRST_DAY + 365;
      constexpr int32_t year_2001 = year_1901 + 36525;
      constexpr int32_t year_2101 = year_2001 + 36524;
      if (days >= year_1901 && days < year_2101) [[likely]] {
        return days < year_2001 ? year_1901 : year_2001;
      }
      const int64_t offset = int64_t(days) - year_2001;
      const int64_t cycle_start =
        FloorDiv(offset, int64_t(Date::DAYS_PER_YEAR_INTERVAL)) *
        Date::DAYS_PER_YEAR_INTERVAL;
      const int64_t century =
        std::min<int64_t>((offset - cycle_start) / 36524, 3);
      return year_2001 + cycle_start + century * 36524;
    }

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return FromDays(Days(ToDays(input)));
    }
  };

  struct DecadeOperator {
    static inline int64_t Days(int32_t days) {
      int64_t start = 0;
      if (TryTableMonthStart(days, Interval::MONTHS_PER_DECADE, start)) {
        return start;
      }
      return YearsStart(days, 10, 0);
    }

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return FromDays(Days(ToDays(input)));
    }
  };

  struct YearOperator {
    static inline int64_t Days(int32_t days) {
      int64_t start = 0;
      if (TryTableMonthStart(days, Interval::MONTHS_PER_YEAR, start)) {
        return start;
      }
      return ToYearDay(days).year_start;
    }

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return FromDays(Days(ToDays(input)));
    }
  };

  struct QuarterOperator {
    static inline int64_t Days(int32_t days) {
      int64_t start = 0;
      if (TryTableMonthStart(days, Interval::MONTHS_PER_QUARTER, start)) {
        return start;
      }
      const auto yd = ToYearDay(days);
      return MonthStart(yd, 1 + ((MonthOf(yd) - 1) / 3) * 3);
    }

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return FromDays(Days(ToDays(input)));
    }
  };

  struct MonthOperator {
    static inline int64_t Days(int32_t days) {
      int64_t start = 0;
      if (TryTableMonthStart(days, 1, start)) {
        return start;
      }
      const auto yd = ToYearDay(days);
      return MonthStart(yd, MonthOf(yd));
    }

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return FromDays(Days(ToDays(input)));
    }
  };

  struct WeekOperator {
    static inline int64_t Days(int32_t days) {
      return EPOCH_MONDAY +
             FloorDiv(days - EPOCH_MONDAY, int64_t(Interval::DAYS_PER_WEEK)) *
               Interval::DAYS_PER_WEEK;
    }

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return FromDays(Days(ToDays(input)));
    }
  };

  struct ISOYearOperator {
    static inline int64_t Days(int32_t days) {
      const auto thursday =
        UnsafeNumericCast<int32_t>(WeekOperator::Days(days) + 3);
      const auto january_fourth = YearStart(ToYearDay(thursday).year) + 3;
      return WeekOperator::Days(UnsafeNumericCast<int32_t>(january_fourth));
    }

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return FromDays(Days(ToDays(input)));
    }
  };

  struct DayOperator {
    static inline int64_t Days(int32_t days) { return days; }

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return TruncFixed(input, Interval::MICROS_PER_DAY);
    }
  };

  struct HourOperator {
    static constexpr int64_t MICROS = Interval::MICROS_PER_HOUR;

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return TruncFixed(input, MICROS);
    }
  };

  struct MinuteOperator {
    static constexpr int64_t MICROS = Interval::MICROS_PER_MINUTE;

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return TruncFixed(input, MICROS);
    }
  };

  struct SecondOperator {
    static constexpr int64_t MICROS = Interval::MICROS_PER_SEC;

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return TruncFixed(input, MICROS);
    }
  };

  struct MillisecondOperator {
    static constexpr int64_t MICROS = Interval::MICROS_PER_MSEC;

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return TruncFixed(input, MICROS);
    }
  };

  struct MicrosecondOperator {
    static constexpr int64_t MICROS = 1;

    template<typename TA, typename TR>
    static inline TR Operation(TA input) {
      return TruncFixed(input, MICROS);
    }
  };

  template<typename FUNC>
  static inline auto Dispatch(DatePartSpecifier type, FUNC&& func)
    -> decltype(func(DayOperator())) {
    switch (type) {
      case DatePartSpecifier::MILLENNIUM:
        return func(MillenniumOperator());
      case DatePartSpecifier::CENTURY:
        return func(CenturyOperator());
      case DatePartSpecifier::DECADE:
        return func(DecadeOperator());
      case DatePartSpecifier::YEAR:
        return func(YearOperator());
      case DatePartSpecifier::QUARTER:
        return func(QuarterOperator());
      case DatePartSpecifier::MONTH:
        return func(MonthOperator());
      case DatePartSpecifier::WEEK:
      case DatePartSpecifier::YEARWEEK:
        return func(WeekOperator());
      case DatePartSpecifier::ISOYEAR:
        return func(ISOYearOperator());
      case DatePartSpecifier::DAY:
      case DatePartSpecifier::DOW:
      case DatePartSpecifier::ISODOW:
      case DatePartSpecifier::DOY:
      case DatePartSpecifier::JULIAN_DAY:
        return func(DayOperator());
      case DatePartSpecifier::HOUR:
        return func(HourOperator());
      case DatePartSpecifier::MINUTE:
        return func(MinuteOperator());
      case DatePartSpecifier::SECOND:
      case DatePartSpecifier::EPOCH:
        return func(SecondOperator());
      case DatePartSpecifier::MILLISECONDS:
        return func(MillisecondOperator());
      case DatePartSpecifier::MICROSECONDS:
        return func(MicrosecondOperator());
      default:
        throw NotImplementedException(
          "Specifier type not implemented for DATETRUNC");
    }
  }

  template<typename TA, typename TR>
  static inline TR Element(DatePartSpecifier type, TA element) {
    if (!Value::IsFinite(element)) {
      return Cast::template Operation<TA, TR>(element);
    }
    return Dispatch(type, [&](auto op) {
      return decltype(op)::template Operation<TA, TR>(element);
    });
  }
};

template<>
inline interval_t DateTrunc::MillenniumOperator::Operation(interval_t input) {
  input.days = 0;
  input.micros = 0;
  input.months = (input.months / Interval::MONTHS_PER_MILLENIUM) *
                 Interval::MONTHS_PER_MILLENIUM;
  return input;
}

template<>
inline interval_t DateTrunc::CenturyOperator::Operation(interval_t input) {
  input.days = 0;
  input.micros = 0;
  input.months = (input.months / Interval::MONTHS_PER_CENTURY) *
                 Interval::MONTHS_PER_CENTURY;
  return input;
}

template<>
inline interval_t DateTrunc::DecadeOperator::Operation(interval_t input) {
  input.days = 0;
  input.micros = 0;
  input.months =
    (input.months / Interval::MONTHS_PER_DECADE) * Interval::MONTHS_PER_DECADE;
  return input;
}

template<>
inline interval_t DateTrunc::YearOperator::Operation(interval_t input) {
  input.days = 0;
  input.micros = 0;
  input.months =
    (input.months / Interval::MONTHS_PER_YEAR) * Interval::MONTHS_PER_YEAR;
  return input;
}

template<>
inline interval_t DateTrunc::QuarterOperator::Operation(interval_t input) {
  input.days = 0;
  input.micros = 0;
  input.months = (input.months / Interval::MONTHS_PER_QUARTER) *
                 Interval::MONTHS_PER_QUARTER;
  return input;
}

template<>
inline interval_t DateTrunc::MonthOperator::Operation(interval_t input) {
  input.days = 0;
  input.micros = 0;
  return input;
}

template<>
inline interval_t DateTrunc::WeekOperator::Operation(interval_t input) {
  input.micros = 0;
  input.days = (input.days / Interval::DAYS_PER_WEEK) * Interval::DAYS_PER_WEEK;
  return input;
}

template<>
inline interval_t DateTrunc::ISOYearOperator::Operation(interval_t input) {
  return YearOperator::Operation<interval_t, interval_t>(input);
}

template<>
inline interval_t DateTrunc::DayOperator::Operation(interval_t input) {
  input.micros = 0;
  return input;
}

template<>
inline interval_t DateTrunc::HourOperator::Operation(interval_t input) {
  input.micros =
    (input.micros / Interval::MICROS_PER_HOUR) * Interval::MICROS_PER_HOUR;
  return input;
}

template<>
inline interval_t DateTrunc::MinuteOperator::Operation(interval_t input) {
  input.micros =
    (input.micros / Interval::MICROS_PER_MINUTE) * Interval::MICROS_PER_MINUTE;
  return input;
}

template<>
inline interval_t DateTrunc::SecondOperator::Operation(interval_t input) {
  input.micros =
    (input.micros / Interval::MICROS_PER_SEC) * Interval::MICROS_PER_SEC;
  return input;
}

template<>
inline interval_t DateTrunc::MillisecondOperator::Operation(interval_t input) {
  input.micros =
    (input.micros / Interval::MICROS_PER_MSEC) * Interval::MICROS_PER_MSEC;
  return input;
}

template<>
inline interval_t DateTrunc::MicrosecondOperator::Operation(interval_t input) {
  return input;
}

}  // namespace duckdb
