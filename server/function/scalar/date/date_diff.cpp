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

#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>

#include <algorithm>
#include <array>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/date.hpp"
#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "server/function/scalar/date/bucket_rows.hpp"
#include "server/function/scalar/date/civil_rows.hpp"
#include "server/function/scalar/date/date_part_reader.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/zoned_date_functions.hpp"
#include "server/function/scalar/timestamptz/zoned_timestamp.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

constexpr int64_t MonthsPerPart(DatePartSpecifier part) {
  switch (part) {
    case DatePartSpecifier::MONTH:
      return 1;
    case DatePartSpecifier::QUARTER:
      return Interval::MONTHS_PER_QUARTER;
    case DatePartSpecifier::YEAR:
    case DatePartSpecifier::ISOYEAR:
      return Interval::MONTHS_PER_YEAR;
    case DatePartSpecifier::DECADE:
      return Interval::MONTHS_PER_DECADE;
    case DatePartSpecifier::CENTURY:
      return Interval::MONTHS_PER_CENTURY;
    case DatePartSpecifier::MILLENNIUM:
      return Interval::MONTHS_PER_MILLENIUM;
    default:
      return 0;
  }
}

constexpr int64_t MicrosPerPart(DatePartSpecifier part) {
  switch (part) {
    case DatePartSpecifier::MICROSECONDS:
      return 1;
    case DatePartSpecifier::MILLISECONDS:
      return Interval::MICROS_PER_MSEC;
    case DatePartSpecifier::SECOND:
    case DatePartSpecifier::EPOCH:
      return Interval::MICROS_PER_SEC;
    case DatePartSpecifier::MINUTE:
      return Interval::MICROS_PER_MINUTE;
    case DatePartSpecifier::HOUR:
      return Interval::MICROS_PER_HOUR;
    case DatePartSpecifier::DAY:
    case DatePartSpecifier::DOW:
    case DatePartSpecifier::ISODOW:
    case DatePartSpecifier::DOY:
    case DatePartSpecifier::JULIAN_DAY:
      return Interval::MICROS_PER_DAY;
    case DatePartSpecifier::WEEK:
    case DatePartSpecifier::YEARWEEK:
      return Interval::MICROS_PER_WEEK;
    default:
      return 0;
  }
}

constexpr bool IsShorterThanDay(DatePartSpecifier part) {
  const auto micros = MicrosPerPart(part);
  return micros > 0 && micros < Interval::MICROS_PER_DAY;
}

int64_t Subtract(int64_t end, int64_t start) {
  return SubtractOperatorOverflowCheck::Operation<int64_t, int64_t, int64_t>(
    end, start);
}

//! Rounds down, also below 0: the shift is a multiple of every period and
//! larger than any year or month
template<int64_t PERIOD>
int64_t PeriodsUpTo(int64_t number) {
  constexpr int64_t shift = 72000000;
  static_assert(shift % PERIOD == 0);
  return static_cast<uint32_t>(number + shift) / static_cast<uint32_t>(PERIOD);
}

template<int64_t MICROS>
int64_t WholeUnits(int64_t start, int64_t end, int64_t shift = 0) {
  int64_t elapsed;
  if (!TrySubtractOperator::Operation(end, start, elapsed) ||
      !TryAddOperator::Operation(elapsed, shift, elapsed)) [[unlikely]] {
    return static_cast<int64_t>((__int128(end) - start + shift) / MICROS);
  }
  return elapsed / MICROS;
}

int64_t MonthNumber(date_t date) {
  int32_t year, month, day;
  Date::Convert(date, year, month, day);
  return year * Interval::MONTHS_PER_YEAR + month - 1;
}

int64_t MonthNumber(timestamp_t timestamp) {
  return MonthNumber(Timestamp::GetDate(timestamp));
}

// This function is an implementation of the "period-crossing" date difference
// function from T-SQL
// https://docs.microsoft.com/en-us/sql/t-sql/functions/datediff-transact-sql?view=sql-server-ver15
struct DateDiff {
  static constexpr auto NAME = "DATEDIFF";

  template<DatePartSpecifier PART>
  static constexpr bool CountsInstants() {
    return MicrosPerPart(PART) > 0 &&
           MicrosPerPart(PART) <= Interval::MICROS_PER_SEC;
  }

  template<DatePartSpecifier PART>
  static int64_t Count(date_t start, date_t end) {
    constexpr auto months = MonthsPerPart(PART);
    constexpr auto micros = MicrosPerPart(PART);
    if constexpr (PART == DatePartSpecifier::ISOYEAR) {
      return Date::ExtractISOYearNumber(end) -
             Date::ExtractISOYearNumber(start);
    } else if constexpr (months >= Interval::MONTHS_PER_YEAR) {
      constexpr auto years = months / Interval::MONTHS_PER_YEAR;
      constexpr auto first_year =
        months >= Interval::MONTHS_PER_CENTURY ? 1 : 0;
      return PeriodsUpTo<years>(Date::ExtractYear(end) - first_year) -
             PeriodsUpTo<years>(Date::ExtractYear(start) - first_year);
    } else if constexpr (months > 0) {
      return PeriodsUpTo<months>(MonthNumber(end)) -
             PeriodsUpTo<months>(MonthNumber(start));
    } else if constexpr (micros >= Interval::MICROS_PER_SEC) {
      const auto days = int64_t(end.days) - int64_t(start.days);
      if constexpr (PART == DatePartSpecifier::WEEK) {
        // Weeks do not count Monday crossings, just distance
        return days / Interval::DAYS_PER_WEEK;
      } else {
        return days * (Interval::MICROS_PER_DAY / micros);
      }
    } else {
      return Subtract(Date::EpochMicroseconds(end) / micros,
                      Date::EpochMicroseconds(start) / micros);
    }
  }

  template<DatePartSpecifier PART>
  static int64_t Count(timestamp_t start, timestamp_t end) {
    constexpr auto micros = MicrosPerPart(PART);
    if constexpr (PART == DatePartSpecifier::MICROSECONDS) {
      return Subtract(end.value, start.value);
    } else if constexpr (IsShorterThanDay(PART)) {
      return Truncate(end.value, micros) - Truncate(start.value, micros);
    } else {
      return Count<PART>(Timestamp::GetDate(start), Timestamp::GetDate(end));
    }
  }

  template<DatePartSpecifier PART>
  static int64_t Count(const LocalTimestamp& start, const LocalTimestamp& end) {
    return Count<PART>(start.date, end.date);
  }

  template<DatePartSpecifier PART>
  static int64_t Count(const ZonedTimestamp& start, const ZonedTimestamp& end) {
    if constexpr (IsShorterThanDay(PART)) {
      constexpr auto micros = MicrosPerPart(PART);
      return WholeUnits<micros>(
        start.instant.value, end.instant.value,
        start.PastUnitStart(micros) - end.PastUnitStart(micros));
    } else {
      return Count<PART>(start.date, end.date);
    }
  }

  template<DatePartSpecifier PART>
  static int64_t Count(dtime_t start, dtime_t end) {
    constexpr auto micros = MicrosPerPart(PART);
    return end.value / micros - start.value / micros;
  }

  template<DatePartSpecifier PART>
  static bool Batch(const date_t* starts, const date_t* ends, idx_t count,
                    int64_t* result) {
    return CountDays<PART>(&starts->days, &ends->days, count, result);
  }

  template<DatePartSpecifier PART>
  static bool Batch(const timestamp_t* starts, const timestamp_t* ends,
                    idx_t count, int64_t* result) {
    if constexpr (!IsShorterThanDay(PART)) {
      return CountDays<PART>(&starts->value, &ends->value, count, result);
    } else {
      constexpr auto micros = MicrosPerPart(PART);
      std::array<int64_t, ScalarExecutor::BATCH_SIZE> first;
      if (!irs::buckets::BucketNumbers(&starts->value, count, micros, 0,
                                       first.data()) ||
          !irs::buckets::BucketNumbers(&ends->value, count, micros, 0,
                                       result)) {
        return false;
      }
      for (idx_t row = 0; row < count; row++) {
        result[row] -= first[row];
      }
      return true;
    }
  }

 private:
  template<DatePartSpecifier PART>
  IRS_FORCE_INLINE static uint32_t PeriodOfDay(uint32_t day) {
    constexpr uint32_t months = MonthsPerPart(PART);
    if constexpr (PART == DatePartSpecifier::ISOYEAR) {
      return irs::civil::SplitDay(irs::civil::ThursdayOfWeek(day))
        .CalendarYear();
    } else if constexpr (months > 0) {
      constexpr uint32_t first_month =
        months >= Interval::MONTHS_PER_CENTURY ? Interval::MONTHS_PER_YEAR : 0;
      return (irs::civil::MonthNumber(day) - first_month) / months;
    } else {
      return day;
    }
  }

  template<DatePartSpecifier PART, typename T>
  static bool CountDays(const T* starts, const T* ends, idx_t count,
                        int64_t* result) {
    irs::civil::Words first;
    irs::civil::Words last;
    if (!irs::civil::LoadDays(starts, count, first.data()) ||
        !irs::civil::LoadDays(ends, count, last.data())) {
      return false;
    }
    for (idx_t row = 0; row < count; row++) {
      last[row] = PeriodOfDay<PART>(last[row]) - PeriodOfDay<PART>(first[row]);
    }
    constexpr auto micros = MicrosPerPart(PART);
    constexpr int32_t days_per_part =
      std::max<int64_t>(micros / Interval::MICROS_PER_DAY, 1);
    constexpr int64_t parts_per_day =
      micros > 0 ? std::max<int64_t>(Interval::MICROS_PER_DAY / micros, 1) : 1;
    for (idx_t row = 0; row < count; row++) {
      result[row] =
        static_cast<int32_t>(last[row]) / days_per_part * parts_per_day;
    }
    return true;
  }

  // We need to truncate down, not towards 0
  static int64_t Truncate(int64_t value, int64_t units) {
    return (value + (value < 0)) / units - (value < 0);
  }
};

struct DateSub {
  static constexpr auto NAME = "DATESUB";

  template<DatePartSpecifier PART>
  static constexpr bool CountsInstants() {
    return IsShorterThanDay(PART);
  }

  template<DatePartSpecifier PART>
  static int64_t Count(timestamp_t start, timestamp_t end) {
    if constexpr (MonthsPerPart(PART) > 0) {
      return Count<PART>(LocalTimestamp(start.value, 0),
                         LocalTimestamp(end.value, 0));
    } else if constexpr (PART == DatePartSpecifier::MICROSECONDS) {
      return Subtract(end.value, start.value);
    } else {
      return WholeUnits<MicrosPerPart(PART)>(start.value, end.value);
    }
  }

  template<DatePartSpecifier PART>
  static int64_t Count(const LocalTimestamp& start, const LocalTimestamp& end) {
    if constexpr (MonthsPerPart(PART) > 0) {
      return CompleteMonths(start, end) / MonthsPerPart(PART);
    } else {
      return CompleteDays(start, end) /
             (MicrosPerPart(PART) / Interval::MICROS_PER_DAY);
    }
  }

  template<DatePartSpecifier PART>
  static int64_t Count(date_t start, date_t end) {
    return Count<PART>(Timestamp::FromDatetime(start, dtime_t(0)),
                       Timestamp::FromDatetime(end, dtime_t(0)));
  }

  template<DatePartSpecifier PART>
  static int64_t Count(dtime_t start, dtime_t end) {
    return (end.value - start.value) / MicrosPerPart(PART);
  }

 private:
  static int64_t CompleteDays(const LocalTimestamp& start,
                              const LocalTimestamp& end) {
    const auto days = int64_t(end.date.days) - int64_t(start.date.days);
    return days - (days > 0 && end.time < start.time) +
           (days < 0 && end.time > start.time);
  }

  static int64_t CompleteMonths(const LocalTimestamp& start,
                                const LocalTimestamp& end) {
    if (start.date > end.date ||
        (start.date == end.date && start.time > end.time)) {
      return -CompleteMonths(end, start);
    }
    int32_t start_year, start_month, start_day;
    int32_t end_year, end_month, end_day;
    Date::Convert(start.date, start_year, start_month, start_day);
    Date::Convert(end.date, end_year, end_month, end_day);
    const bool ends_month = end_day == Date::MonthDays(end_year, end_month);
    if (ends_month) {
      start_day = std::min(start_day, end_day);
    }
    const bool incomplete =
      end_day < start_day || (end_day == start_day && end.time < start.time);
    return (int64_t(end_year) - start_year) * Interval::MONTHS_PER_YEAR +
           end_month - start_month - incomplete;
  }
};

void CompletePartsRange(int64_t fewest_months, int64_t most_months,
                        int64_t months_per_part, int64_t& min, int64_t& max) {
  min = (fewest_months - (fewest_months > 0)) / months_per_part;
  max = (most_months + (most_months < 0)) / months_per_part;
}

struct PlainCount {
  template<typename Counter, DatePartSpecifier PART>
  static constexpr bool NeedsRows() {
    return false;
  }

  template<typename Counter, DatePartSpecifier PART, typename T>
  bool Batch(const T* starts, const T* ends, idx_t count, int64_t* result) const
    requires requires {
      Counter::template Batch<PART>(starts, ends, count, result);
    }
  {
    return Counter::template Batch<PART>(starts, ends, count, result);
  }

  template<typename Counter, DatePartSpecifier PART, typename T>
  int64_t Operation(T start, T end) const {
    if constexpr (std::is_same_v<T, dtime_t> && !IsShorterThanDay(PART)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("\"time\" units \"",
                absl::AsciiStrToLower(magic_enum::enum_name(PART)),
                "\" not recognized"));
    } else {
      return Counter::template Count<PART>(start, end);
    }
  }
};

struct ZonedCount {
  // Units shorter than a day count instants, but begin where the local time
  // says
  template<typename Counter, DatePartSpecifier PART>
  bool NeedsRows() const {
    return zone && IsShorterThanDay(PART) &&
           !Counter::template CountsInstants<PART>();
  }

  template<typename Counter, DatePartSpecifier PART>
  bool Batch(const timestamp_tz_t* starts, const timestamp_tz_t* ends,
             idx_t count, int64_t* result) const
    requires requires(const timestamp_t* local) {
      Counter::template Batch<PART>(local, local, count, result);
    }
  {
    const auto* const local_zone =
      Counter::template CountsInstants<PART>() ? nullptr : zone;
    LocalRows start_rows;
    LocalRows end_rows;
    const auto* const local_starts = start_rows.Load(local_zone, starts, count);
    const auto* const local_ends = end_rows.Load(local_zone, ends, count);
    return local_starts && local_ends &&
           Counter::template Batch<PART>(local_starts, local_ends, count,
                                         result);
  }

  template<typename Counter, DatePartSpecifier PART, typename T>
  int64_t Operation(T start_p, T end_p) const {
    const auto start = DateTrunc::ToMicros(start_p);
    const auto end = DateTrunc::ToMicros(end_p);
    if constexpr (Counter::template CountsInstants<PART>()) {
      return Counter::template Count<PART>(timestamp_t(start.value),
                                           timestamp_t(end.value));
    } else {
      return Counter::template Count<PART>(ZonedTimestamp(start, zone),
                                           ZonedTimestamp(end, zone));
    }
  }

  const TimestampTzZone* zone;
};

template<typename Counter, typename Visitor>
auto VisitCountedPart(DatePartSpecifier part, Visitor&& visit) {
  using enum DatePartSpecifier;
  switch (part) {
    case YEAR:
      return visit(std::integral_constant<DatePartSpecifier, YEAR>());
    case MONTH:
      return visit(std::integral_constant<DatePartSpecifier, MONTH>());
    case DAY:
    case DOW:
    case ISODOW:
    case DOY:
    case JULIAN_DAY:
      return visit(std::integral_constant<DatePartSpecifier, DAY>());
    case DECADE:
      return visit(std::integral_constant<DatePartSpecifier, DECADE>());
    case CENTURY:
      return visit(std::integral_constant<DatePartSpecifier, CENTURY>());
    case MILLENNIUM:
      return visit(std::integral_constant<DatePartSpecifier, MILLENNIUM>());
    case QUARTER:
      return visit(std::integral_constant<DatePartSpecifier, QUARTER>());
    case WEEK:
    case YEARWEEK:
      return visit(std::integral_constant<DatePartSpecifier, WEEK>());
    case ISOYEAR:
      return visit(std::integral_constant<DatePartSpecifier, ISOYEAR>());
    case MICROSECONDS:
      return visit(std::integral_constant<DatePartSpecifier, MICROSECONDS>());
    case MILLISECONDS:
      return visit(std::integral_constant<DatePartSpecifier, MILLISECONDS>());
    case SECOND:
    case EPOCH:
      return visit(std::integral_constant<DatePartSpecifier, SECOND>());
    case MINUTE:
      return visit(std::integral_constant<DatePartSpecifier, MINUTE>());
    case HOUR:
      return visit(std::integral_constant<DatePartSpecifier, HOUR>());
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Specifier type not implemented for ", Counter::NAME));
  }
}

template<typename Counter, typename T, typename COUNT>
void CountParts(DataChunk& args, Vector& result, COUNT count) {
  D_ASSERT(args.ColumnCount() == 3);
  const auto& part_arg = args.data[0];
  const auto& start_arg = args.data[1];
  const auto& end_arg = args.data[2];

  if (part_arg.GetVectorType() != VectorType::CONSTANT_VECTOR) {
    DatePartReader parts;
    TernaryExecutor::Execute<string_t, T, T, int64_t>(
      part_arg, start_arg, end_arg, result,
      [&](string_t name, T start, T end) -> std::optional<int64_t> {
        if (!start.IsFinite() || !end.IsFinite()) {
          return std::nullopt;
        }
        return VisitCountedPart<Counter>(parts.Read(name), [&](auto part) {
          return count.template Operation<Counter, decltype(part)::value>(start,
                                                                          end);
        });
      });
    return;
  }

  // Common case of constant part.
  if (ConstantVector::IsNull(part_arg)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG(Counter::NAME, " called with constant NULL part"));
  }
  const auto name = *ConstantVector::GetData<string_t>(part_arg);
  VisitCountedPart<Counter>(GetDatePartSpecifier(name.AsView()), [&](
                                                                   auto part) {
    static constexpr auto PART = decltype(part)::value;
    const auto count_row = [count](T start, T end) -> std::optional<int64_t> {
      if (!start.IsFinite() || !end.IsFinite()) {
        return std::nullopt;
      }
      return count.template Operation<Counter, PART>(start, end);
    };
    const auto count_batch =
      [count](const auto* starts, const auto* ends, idx_t rows, int64_t* counts)
      requires requires {
        count.template Batch<Counter, PART>(starts, ends, rows, counts);
      }
    { return count.template Batch<Counter, PART>(starts, ends, rows, counts); };
    const auto execute = [&](auto operation) {
      BinaryExecutor::Execute<T, T, int64_t>(start_arg, end_arg, result,
                                             operation);
    };
    if (count.template NeedsRows<Counter, PART>()) {
      execute(count_row);
    } else {
      execute(absl::Overload{count_row, count_batch});
    }
  });
}

template<typename T>
std::unique_ptr<BaseStatistics> CompleteMonthsStatistics(
  ClientContext&, FunctionStatisticsInput& input) {
  DatePartSpecifier part;
  const auto& starts = input.child_stats[1];
  const auto& ends = input.child_stats[2];
  if (!TryGetConstantPart(*input.expr.GetChildren()[0], part) ||
      !NumericStats::HasMinMax(starts) || !NumericStats::HasMinMax(ends)) {
    return nullptr;
  }
  const auto first_start = NumericStats::GetMin<T>(starts);
  const auto last_start = NumericStats::GetMax<T>(starts);
  const auto first_end = NumericStats::GetMin<T>(ends);
  const auto last_end = NumericStats::GetMax<T>(ends);
  if (!first_start.IsFinite() || !last_start.IsFinite() ||
      !first_end.IsFinite() || !last_end.IsFinite()) {
    return nullptr;
  }
  const auto months = MonthsPerPart(part);
  int64_t min;
  int64_t max;
  CompletePartsRange(MonthNumber(first_end) - MonthNumber(last_start),
                     MonthNumber(last_end) - MonthNumber(first_start), months,
                     min, max);
  auto result = BaseStatistics::CreateUnknown(LogicalType::BIGINT);
  NumericStats::SetMin(result, Value::BIGINT(min));
  NumericStats::SetMax(result, Value::BIGINT(max));
  return result.ToUnique();
}

template<typename T>
std::unique_ptr<FunctionData> BindDateSub(BindScalarFunctionInput& input) {
  const auto name = input.TryGetConstant(0);
  DatePartSpecifier part;
  const bool known = name && !name->IsNull() &&
                     TryGetDatePartSpecifier(StringValue::Get(*name), part);
  if (known && MicrosPerPart(part) > 0) {
    return nullptr;
  }
  auto& function = input.GetBoundFunction();
  function.DropArgProperties();
  if constexpr (!std::is_same_v<T, dtime_t>) {
    if (known && MonthsPerPart(part) > 0) {
      function.SetStatisticsCallback(CompleteMonthsStatistics<T>);
    }
  }
  return nullptr;
}

template<typename Counter, typename T>
void CountPartsFunction(DataChunk& args, ExpressionState&, Vector& result) {
  CountParts<Counter, T>(args, result, PlainCount());
}

template<typename Counter, typename T>
void CountZonedPartsFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
  const auto& info = downCast<ICUDateFunc::BindData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
  CountParts<Counter, T>(args, result, ZonedCount{info.zone.get()});
}

template<typename Counter>
scalar_function_t ZonedFunction(LogicalTypeId type) {
  if (type == LogicalTypeId::TIMESTAMP_TZ_NS) {
    return CountZonedPartsFunction<Counter, timestamp_tz_ns_t>;
  }
  return CountZonedPartsFunction<Counter, timestamp_tz_t>;
}

template<typename Counter, DatePartSpecifier PART, typename T>
std::unique_ptr<BaseStatistics> PropagateZonedCount(
  ClientContext&, FunctionStatisticsInput& input) {
  const auto* zone =
    downCast<ICUDateFunc::BindData>(*input.bind_data).zone.get();
  const auto start = LocalRange::TryGet<T>(input.child_stats[1], zone);
  const auto end = LocalRange::TryGet<T>(input.child_stats[2], zone);
  if (!start || !end) {
    return nullptr;
  }
  int64_t min;
  int64_t max;
  if constexpr (IsShorterThanDay(PART)) {
    constexpr auto micros = MicrosPerPart(PART);
    int64_t first_start;
    int64_t last_start;
    int64_t first_end;
    int64_t last_end;
    if (!start->TryUnitStarts(micros, first_start, last_start) ||
        !end->TryUnitStarts(micros, first_end, last_end) ||
        !TrySubtractOperator::Operation(first_end, last_start, min) ||
        !TrySubtractOperator::Operation(last_end, first_start, max)) {
      return nullptr;
    }
    min /= micros;
    max /= micros;
  } else if constexpr (std::is_same_v<Counter, DateSub> &&
                       MonthsPerPart(PART) > 0) {
    CompletePartsRange(
      MonthNumber(end->min.date) - MonthNumber(start->max.date),
      MonthNumber(end->max.date) - MonthNumber(start->min.date),
      MonthsPerPart(PART), min, max);
  } else {
    min = Counter::template Count<PART>(start->max, end->min);
    max = Counter::template Count<PART>(start->min, end->max);
  }
  auto result = NumericStats::CreateEmpty(LogicalType::BIGINT);
  NumericStats::SetMin(result, min);
  NumericStats::SetMax(result, max);
  result.CombineValidity(input.child_stats[1], input.child_stats[2]);
  return result.ToUnique();
}

template<typename Counter>
function_statistics_t ZonedStatistics(DatePartSpecifier part,
                                      LogicalTypeId type) {
  return VisitCountedPart<Counter>(
    part, [type](auto tag) -> function_statistics_t {
      constexpr auto PART = decltype(tag)::value;
      if constexpr (Counter::template CountsInstants<PART>()) {
        return nullptr;
      } else if (type == LogicalTypeId::TIMESTAMP_TZ_NS) {
        return PropagateZonedCount<Counter, PART, timestamp_tz_ns_t>;
      } else {
        return PropagateZonedCount<Counter, PART, timestamp_tz_t>;
      }
    });
}

template<typename Counter>
int64_t CountZonedPart(DatePartSpecifier part, timestamp_tz_t start,
                       timestamp_tz_t end, const TimestampTzZone* zone) {
  return VisitCountedPart<Counter>(part, [&](auto tag) {
    return ZonedCount{zone}.template Operation<Counter, decltype(tag)::value>(
      start, end);
  });
}

template<typename Counter, typename T>
ScalarFunction MakeCountFunction(const LogicalType& type) {
  ScalarFunction function({}, LogicalType::BIGINT,
                          CountPartsFunction<Counter, T>);
  function.GetSignature()
    .AddParameter("part", LogicalType::VARCHAR)
    .AddParameter("startdate", type)
    .AddParameter("enddate", type);
  if constexpr (std::is_same_v<Counter, DateSub>) {
    function.SetBindCallback(BindDateSub<T>);
  }
  function.SetArgProperties(1, ArgProperties().NonIncreasing());
  function.SetArgProperties(2, ArgProperties().NonDecreasing());
  return function;
}

template<typename Counter>
ScalarFunctionSet MakeCountFunctions(Identifier name) {
  ScalarFunctionSet functions(std::move(name));
  functions.AddFunction(MakeCountFunction<Counter, date_t>(LogicalType::DATE));
  functions.AddFunction(
    MakeCountFunction<Counter, timestamp_t>(LogicalType::TIMESTAMP));
  functions.AddFunction(MakeCountFunction<Counter, dtime_t>(LogicalType::TIME));
  // throws for unsupported date parts, and when the difference overflows
  functions.SetFallible();
  return functions;
}

}  // namespace

scalar_function_t ZonedDateDiff::Function(LogicalTypeId type) {
  return ZonedFunction<DateDiff>(type);
}

function_statistics_t ZonedDateDiff::Statistics(DatePartSpecifier part,
                                                LogicalTypeId type) {
  return ZonedStatistics<DateDiff>(part, type);
}

int64_t ZonedDateDiff::Count(DatePartSpecifier part, timestamp_tz_t start,
                             timestamp_tz_t end, const TimestampTzZone* zone) {
  return CountZonedPart<DateDiff>(part, start, end, zone);
}

scalar_function_t ZonedDateSub::Function(LogicalTypeId type) {
  return ZonedFunction<DateSub>(type);
}

function_statistics_t ZonedDateSub::Statistics(DatePartSpecifier part,
                                               LogicalTypeId type) {
  return ZonedStatistics<DateSub>(part, type);
}

int64_t ZonedDateSub::Count(DatePartSpecifier part, timestamp_tz_t start,
                            timestamp_tz_t end, const TimestampTzZone* zone) {
  return CountZonedPart<DateSub>(part, start, end, zone);
}

ScalarFunctionSet DateDiffFun::GetFunctions() {
  return MakeCountFunctions<DateDiff>("date_diff");
}

ScalarFunctionSet DateSubFun::GetFunctions() {
  return MakeCountFunctions<DateSub>("date_sub");
}

}  // namespace duckdb
