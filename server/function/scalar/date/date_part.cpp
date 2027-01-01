////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/types/civil.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/logical_type_axis.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/operator/coarsen_timestamp.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/operator/temporal_cast.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
<<<<<<< HEAD
#include "iresearch/utils/system/cpu_features.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/date/bucket_rows.hpp"
=======
#include "iresearch/vector/executor/scalar.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/date/civil_days.hpp"
>>>>>>> origin/main
#include "server/function/scalar/date/civil_rows.hpp"
#include "server/function/scalar/date/date_bucket_rewrite.hpp"
#include "server/function/scalar/date/date_part_reader.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/zoned_date_functions.hpp"
#include "server/function/scalar/timestamptz/zoned_timestamp.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

namespace civil = irs::civil;

namespace {

template<int64_t UNIT>
int64_t FloorRemainder(int64_t value) {
  const auto remainder = value % UNIT;
  return remainder < 0 ? remainder + UNIT : remainder;
}

constexpr bool IsTimePart(DatePartSpecifier part) {
  switch (part) {
    case DatePartSpecifier::MICROSECONDS:
    case DatePartSpecifier::MILLISECONDS:
    case DatePartSpecifier::SECOND:
    case DatePartSpecifier::MINUTE:
    case DatePartSpecifier::HOUR:
    case DatePartSpecifier::EPOCH:
    case DatePartSpecifier::TIMEZONE:
    case DatePartSpecifier::TIMEZONE_HOUR:
    case DatePartSpecifier::TIMEZONE_MINUTE:
      return true;
    default:
      return false;
  }
}

[[noreturn]] IRS_NO_INLINE void ThrowUnitsNotRecognized(
  std::string_view type, std::string_view units) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(type, " units \"", units, "\" not recognized"));
}

DatePartSpecifier GetDateTypePartSpecifier(const std::string& specifier,
                                           const LogicalType& type) {
  const auto part = GetDatePartSpecifier(specifier);
  switch (type.id()) {
    case LogicalType::TIMESTAMP:
    case LogicalType::TIMESTAMP_S:
    case LogicalType::TIMESTAMP_MS:
    case LogicalType::TIMESTAMP_NS:
    case LogicalType::TIMESTAMP_TZ:
    case LogicalType::DATE:
      return part;
    case LogicalType::TIME:
    case LogicalType::TIME_NS:
    case LogicalType::TIME_TZ:
      if (IsTimePart(part)) {
        return part;
      }
      break;
    case LogicalType::INTERVAL:
      switch (part) {
        case DatePartSpecifier::YEAR:
        case DatePartSpecifier::MONTH:
        case DatePartSpecifier::DAY:
        case DatePartSpecifier::DECADE:
        case DatePartSpecifier::CENTURY:
        case DatePartSpecifier::QUARTER:
        case DatePartSpecifier::MILLENNIUM:
        case DatePartSpecifier::MICROSECONDS:
        case DatePartSpecifier::MILLISECONDS:
        case DatePartSpecifier::SECOND:
        case DatePartSpecifier::MINUTE:
        case DatePartSpecifier::HOUR:
        case DatePartSpecifier::EPOCH:
          return part;
        default:
          break;
      }
      break;
    default:
      break;
  }

  const auto type_name =
    absl::AsciiStrToLower(magic_enum::enum_name(type.id()));
  ThrowUnitsNotRecognized(absl::StrCat("\"", type_name, "\""), specifier);
}

template<int64_t MIN, int64_t MAX, typename T>
std::unique_ptr<BaseStatistics> PropagateSimpleDatePartStatistics(
  std::span<BaseStatistics> child_stats) {
  // we can only propagate simple date part statistics if the child has stats
  auto& nstats = child_stats[0];
  if (!NumericStats::HasMinMax(nstats)) {
    return nullptr;
  }
  auto min = NumericStats::GetMin<T>(nstats);
  auto max = NumericStats::GetMax<T>(nstats);
  if (min > max) {
    return nullptr;
  }
  // Infinities produce a NULL date part even though the input is not NULL,
  // so we cannot propagate the validity (and thus the stats) in that case
  if (!Value::IsFinite(min) || !Value::IsFinite(max)) {
    return nullptr;
  }
  // the min and max can never exceed these bounds
  auto result = NumericStats::CreateEmpty(LogicalType::BIGINT);
  result.CopyValidity(child_stats[0]);
  NumericStats::SetMin(result, Value::BIGINT(MIN));
  NumericStats::SetMax(result, Value::BIGINT(MAX));
  return result.ToUnique();
}

<<<<<<< HEAD
=======
struct AnyDay {
  int64_t day;

  CivilYearDay YearDay() const { return AnyDayToYearDay(day); }
  uint32_t Month() const { return AnyDayToCivil(day).month; }
  uint32_t Day() const { return AnyDayToCivil(day).day; }
  int32_t IsoWeekday() const {
    return Date::ExtractISODayOfTheWeek(date_t(static_cast<int32_t>(day)));
  }
  AnyDay Thursday() const { return {day + 4 - IsoWeekday()}; }
};

IRS_FORCE_INLINE inline bool ToFourDigitDay(date_t input, uint32_t& day) {
  day = static_cast<uint32_t>(input.days) + civil::kEpochDay;
  return civil::IsDayOfFourDigitYear(input.days);
}

IRS_FORCE_INLINE inline bool ToFourDigitDay(timestamp_t input, uint32_t& day) {
  const bool fits = civil::IsFourDigitYear(input.value);
  day = civil::DayOfMicros(civil::SinceFirstDay(fits ? input.value : 0));
  return fits;
}

>>>>>>> origin/main
struct DatePart {
  static dtime_t AsTime(dtime_ns_t input) {
    return dtime_t(input.value / Interval::NANOS_PER_MICRO);
  }

  template<typename OP, typename TR, typename TA>
  IRS_FORCE_INLINE static TR Extract(TA input) {
    if constexpr (requires { OP::Of(input); }) {
      return OP::Of(input);
    } else if constexpr (std::is_same_v<TA, date_t>) {
      return OP::OfDay(AnyDay{input.days});
    } else if constexpr (std::is_same_v<TA, timestamp_t>) {
      D_ASSERT(input.IsFinite());
      return Extract<OP, TR>(Timestamp::GetDate(input));
    } else if constexpr (std::is_same_v<TA, ZonedTimestamp>) {
      if constexpr (requires { OP::Of(input.time); }) {
        return OP::Of(input.time);
      } else {
        return Extract<OP, TR>(input.date);
      }
    } else if constexpr (std::is_same_v<TA, dtime_ns_t>) {
      return Extract<OP, TR>(AsTime(input));
    } else if constexpr (std::is_same_v<TA, dtime_tz_t>) {
      return Extract<OP, TR>(input.time());
    } else if constexpr (std::is_same_v<TA, interval_t>) {
      ThrowUnitsNotRecognized("interval", OP::kUnits);
    } else {
      static_assert(std::is_same_v<TA, dtime_t>);
      ThrowUnitsNotRecognized("\"time\"", OP::kUnits);
    }
  }

  //! Evaluates the operator without throwing: operators whose result can
  //! overflow define a TryOf
  template<typename OP, typename T, typename TR>
  static bool TryExtract(T input, TR& result) {
    if constexpr (requires { OP::TryOf(input, result); }) {
      return OP::TryOf(input, result);
    } else {
      result = Extract<OP, TR>(input);
      return true;
    }
  }

  template<typename T, typename OP, typename TR = int64_t>
  static std::unique_ptr<BaseStatistics> PropagateDatePartStatistics(
    std::span<BaseStatistics> child_stats,
    const LogicalType& stats_type = LogicalType::BIGINT) {
    // we can only propagate complex date part stats if the child has stats
    auto& nstats = child_stats[0];
    if (!NumericStats::HasMinMax(nstats)) {
      return nullptr;
    }
    // run the operator on both the min and the max, this gives us the [min,
    // max] bound
    auto min = NumericStats::GetMin<T>(nstats);
    auto max = NumericStats::GetMax<T>(nstats);
    if (min > max) {
      return nullptr;
    }
    // Infinities prevent us from computing generic ranges
    if (!min.IsFinite() || !max.IsFinite()) {
      return nullptr;
    }
    TR min_part;
    TR max_part;
    if (!TryExtract<OP>(min, min_part) || !TryExtract<OP>(max, max_part)) {
      // the bounds are not representable (e.g. epoch_ns overflow): the error is
      // raised per row during execution
      return nullptr;
    }
    auto result = NumericStats::CreateEmpty(stats_type);
    NumericStats::SetMin(result, Value(min_part));
    NumericStats::SetMax(result, Value(max_part));
    result.CopyValidity(child_stats[0]);
    return result.ToUnique();
  }

  //! Some parts (e.g. month) are monotone as long as the input stays within a
  //! single parent period (e.g. year) If so, evaluating the part at the
  //! endpoints gives exact bounds - otherwise fall back to the fixed [MIN, MAX]
  template<int64_t MIN, int64_t MAX, typename T, typename OP,
           typename PARENT_OP>
  static std::unique_ptr<BaseStatistics> PropagatePartWithinParentStatistics(
    std::span<BaseStatistics> child_stats) {
    auto& nstats = child_stats[0];
    if (!NumericStats::HasMinMax(nstats)) {
      return nullptr;
    }
    auto min = NumericStats::GetMin<T>(nstats);
    auto max = NumericStats::GetMax<T>(nstats);
    // an invalid range gives no bounds to propagate
    if (min > max) {
      return nullptr;
    }
    // Infinities produce a NULL date part even though the input is not NULL,
    // so we cannot propagate the validity (and thus the stats) in that case
    if (!Value::IsFinite(min) || !Value::IsFinite(max)) {
      return nullptr;
    }
    int64_t part_min = MIN;
    int64_t part_max = MAX;
    // within a single parent period the part cannot wrap around, so the
    // endpoints are exact bounds
    if (Extract<PARENT_OP, int64_t>(min) == Extract<PARENT_OP, int64_t>(max)) {
      part_min = Extract<OP, int64_t>(min);
      part_max = Extract<OP, int64_t>(max);
    }
    auto result = NumericStats::CreateEmpty(LogicalType::BIGINT);
    result.CopyValidity(child_stats[0]);
    NumericStats::SetMin(result, Value::BIGINT(part_min));
    NumericStats::SetMax(result, Value::BIGINT(part_max));
    return result.ToUnique();
  }

  template<typename OP>
  struct PartOperator {
    template<typename TA, typename TR>
    static inline TR Operation(TA input, ValidityMask& mask, idx_t idx,
                               Vector&) {
      if (input.IsFinite()) {
        return Extract<OP, TR>(input);
      } else {
        mask.SetInvalid(idx);
        return TR();
      }
    }

<<<<<<< HEAD
    template<typename TA, typename TR, typename DATA_TYPE>
    static bool Batch(const TA* input, idx_t count, TR* result, DATA_TYPE&)
      requires requires { OP::Batch(input, count, result); }
    {
      return OP::Batch(input, count, result);
    }
  };

  template<typename OP>
  struct LocalPartOperator {
    const TimestampTzZone* zone;

    template<typename TR>
    bool operator()(const timestamp_tz_t* input, idx_t count, TR* result) const
      requires requires(const timestamp_t* local) {
        OP::Batch(local, count, result);
      }
    {
      LocalRows rows;
      const auto* const local = rows.Load(zone, input, count);
      return local && OP::Batch(local, count, result);
    }
  };

  template<typename OP>
  struct DayPart {
    template<typename TA>
    static bool Batch(const TA* input, idx_t count, int64_t* result)
      requires(std::is_same_v<TA, date_t> || std::is_same_v<TA, timestamp_t>)
    {
      static_assert(ScalarExecutor::BATCH_SIZE <= irs::civil::kMaxRows);
      return irs::WithAvx512([&]() IRS_FORCE_INLINE {
        irs::civil::Words parts;
        if (!irs::civil::LoadDays(RawValues(input), count, parts.data())) {
          return false;
        }
        for (idx_t row = 0; row < count; row++) {
          parts[row] = OP::OfDay(parts[row]);
        }
        std::copy_n(parts.data(), count, result);
        return true;
      });
    }

   private:
    static const int32_t* RawValues(const date_t* dates) {
      return &dates->days;
    }
    static const int64_t* RawValues(const timestamp_t* timestamps) {
      return &timestamps->value;
    }
  };

  template<int64_t WITHIN, int64_t UNIT>
  struct TimePart {
    static bool Batch(const timestamp_t* input, idx_t count, int64_t* result) {
      if (!irs::buckets::BucketStarts(&input->value, count, WITHIN, 0,
                                      result)) {
        return false;
      }
      for (idx_t row = 0; row < count; row++) {
        const auto rest = static_cast<uint64_t>(input[row].value - result[row]);
        result[row] = irs::civil::FloorDivide(rest, double{UNIT});
      }
      return true;
    }
=======
    template<typename TA>
    static bool Batch(const TA* input, idx_t count, int64_t* parts,
                      Vector& result)
      requires requires(civil::FourDigitDay day) { OP::OfDay(day); }
    {
      bool four_digits = true;
#pragma clang loop vectorize_width(8)
      for (idx_t row = 0; row < count; row++) {
        uint32_t day;
        four_digits &= ToFourDigitDay(input[row], day);
        parts[row] = OP::OfDay(civil::FourDigitDay{day});
      }
      if (!four_digits) [[unlikely]] {
        ExtractOtherYears(input, count, parts, result);
      }
      return true;
    }

   private:
    template<typename TA>
    IRS_NO_INLINE static void ExtractOtherYears(const TA* input, idx_t count,
                                                int64_t* parts,
                                                Vector& result) {
      auto& validity = FlatVector::ValidityMutable(result);
      const auto begin =
        static_cast<idx_t>(parts - FlatVector::GetData<int64_t>(result));
      for (idx_t row = 0; row < count; row++) {
        uint32_t day;
        if (!ToFourDigitDay(input[row], day)) {
          parts[row] =
            Operation<TA, int64_t>(input[row], validity, begin + row, result);
        }
      }
    }
>>>>>>> origin/main
  };

  template<typename TA, typename TR, typename OP>
  static void UnaryFunction(DataChunk& input, ExpressionState& state,
                            Vector& result) {
    D_ASSERT(input.ColumnCount() >= 1);
    if constexpr (TemporalCast::IS_TIME<TA> || std::is_same_v<TA, interval_t>) {
      UnaryExecutor::Execute<TA, TR>(input.data.back(), result, [](TA value) {
        return Extract<OP, TR>(value);
      });
    } else {
      UnaryExecutor::GenericExecute<TA, TR, PartOperator<OP>>(
        input.data.back(), result, result, true);
    }
  }

  template<typename TR, typename OP>
  static void ZonedFunction(DataChunk& input, ExpressionState& state,
                            Vector& result) {
    const auto& info = downCast<ICUDateFunc::BindData>(
      *downCast<BoundFunctionExpression>(state.expr).BindInfo());
    const auto* const zone = info.zone.get();
    const auto extract = [zone](timestamp_tz_t instant) -> std::optional<TR> {
      if (!instant.IsFinite()) {
        return std::nullopt;
      }
      return OP::template Operation<ZonedTimestamp, TR>(
        ZonedTimestamp(instant, zone));
    };
    UnaryExecutor::Execute<timestamp_tz_t, TR>(
      input.data.back(), result,
<<<<<<< HEAD
      absl::Overload{extract, LocalPartOperator<OP>{zone}});
=======
      [zone = info.zone.get()](timestamp_tz_t instant) -> std::optional<TR> {
        if (!instant.IsFinite()) {
          return std::nullopt;
        }
        return Extract<OP, TR>(ZonedTimestamp(instant, zone));
      });
>>>>>>> origin/main
  }

  template<typename OP>
  static std::unique_ptr<BaseStatistics> PropagateZonedStatistics(
    ClientContext& context, FunctionStatisticsInput& input) {
    const auto& info = downCast<ICUDateFunc::BindData>(*input.bind_data);
    const auto range =
      LocalRange::TryGet<timestamp_tz_t>(input.child_stats[0], info.zone.get());
    timestamp_t local_min;
    timestamp_t local_max;
    if (!range ||
        !Timestamp::TryFromDatetime(range->min.date, range->min.time,
                                    local_min) ||
        !Timestamp::TryFromDatetime(range->max.date, range->max.time,
                                    local_max)) {
      return nullptr;
    }
    std::vector<BaseStatistics> local_stats;
    local_stats.push_back(NumericStats::CreateEmpty(LogicalType::TIMESTAMP));
    local_stats[0].CopyValidity(input.child_stats[0]);
    NumericStats::SetMin(local_stats[0], Value::TIMESTAMP(local_min));
    NumericStats::SetMax(local_stats[0], Value::TIMESTAMP(local_max));
    FunctionStatisticsInput local_input(input.expr, input.bind_data,
                                        local_stats, input.expr_ptr);
    return OP::template PropagateStatistics<timestamp_t>(context, local_input);
  }

  //! The number of the period of years that holds a year: period 1 starts in
  //! year 1, period -1 comes before it
  template<int32_t YEARS, typename YEAR>
  static inline int64_t PeriodOfYear(YEAR year) {
    if constexpr (std::is_signed_v<YEAR>) {
      if (year <= 0) [[unlikely]] {
        return -((YEARS - year) / YEARS);
      }
    }
    return (static_cast<uint32_t>(year) + YEARS - 1) / YEARS;
  }

<<<<<<< HEAD
  struct YearOperator : DayPart<YearOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return irs::civil::SplitDay(day).CalendarYear();
    }

    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return PeriodOfYear<1>(AstronomicalYear(input));
=======
  struct YearOperator {
    static constexpr std::string_view kUnits = "year";

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return PeriodOfYear<1>(day.YearDay().year);
    }
    static int64_t Of(interval_t input) {
      return input.months / Interval::MONTHS_PER_YEAR;
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, YearOperator>(input.child_stats);
    }
  };

<<<<<<< HEAD
  struct MonthOperator : DayPart<MonthOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return irs::civil::SplitDay(day).CalendarMonth();
    }

    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return Date::ExtractMonth(input);
=======
  struct MonthOperator {
    static constexpr std::string_view kUnits = "month";

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return day.Month();
    }
    static int64_t Of(interval_t input) {
      return input.months % Interval::MONTHS_PER_YEAR;
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      // min/max of month operator is [1, 12]
      return PropagatePartWithinParentStatistics<1, 12, T, MonthOperator,
                                                 YearOperator>(
        input.child_stats);
    }
  };

  //! Identifies the calendar month containing the input, used as the parent
  //! period for day statistics
  struct YearMonthParentOperator {
    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return YearOperator::OfDay(day) * 12 + MonthOperator::OfDay(day);
    }
  };

<<<<<<< HEAD
  struct DayOperator : DayPart<DayOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return irs::civil::SplitDay(day).Day();
    }

    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return Date::ExtractDay(input);
=======
  struct DayOperator {
    static constexpr std::string_view kUnits = "day";

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return day.Day();
>>>>>>> origin/main
    }
    static int64_t Of(interval_t input) { return input.days; }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      // min/max of day operator is [1, 31]
      return PropagatePartWithinParentStatistics<1, 31, T, DayOperator,
                                                 YearMonthParentOperator>(
        input.child_stats);
    }
  };

<<<<<<< HEAD
  struct DecadeOperator : DayPart<DecadeOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return YearOperator::OfDay(day) / 10;
    }
=======
  struct DecadeOperator {
    static constexpr std::string_view kUnits = "decade";
>>>>>>> origin/main

    // From the PG docs: "The year field divided by 10"
    template<typename YEAR>
    static inline int64_t DecadeOfYear(YEAR year) {
      if constexpr (std::is_signed_v<YEAR>) {
        if (year < 0) [[unlikely]] {
          return -((9 - year) / 10);
        }
      }
      return static_cast<uint32_t>(year) / 10;
    }

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return DecadeOfYear(day.YearDay().year);
    }
    static int64_t Of(interval_t input) {
      return input.months / Interval::MONTHS_PER_DECADE;
    }
    static int64_t Of(dtime_ns_t) {
      ThrowUnitsNotRecognized("\"time\"", YearOperator::kUnits);
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, DecadeOperator>(input.child_stats);
    }
  };

<<<<<<< HEAD
  struct CenturyOperator : DayPart<CenturyOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return (YearOperator::OfDay(day) + 99) / 100;
    }
=======
  struct CenturyOperator {
    static constexpr std::string_view kUnits = "century";
>>>>>>> origin/main

    // From the PG docs:
    // "The first century starts at 0001-01-01 00:00:00 AD, although they did
    // not know it at the time. This definition applies to all Gregorian
    // calendar countries. There is no century number 0, you go from -1 century
    // to 1 century. If you disagree with this, please write your complaint to:
    // Pope, Cathedral Saint-Peter of Roma, Vatican." (To be fair, His Holiness
    // had nothing to do with this - it was the lack of zero in the counting
    // systems of the time...)
    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return PeriodOfYear<100>(day.YearDay().year);
    }
    static int64_t Of(interval_t input) {
      return input.months / Interval::MONTHS_PER_CENTURY;
    }
    static int64_t Of(dtime_ns_t) {
      ThrowUnitsNotRecognized("\"time\"", YearOperator::kUnits);
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, CenturyOperator>(input.child_stats);
    }
  };

<<<<<<< HEAD
  struct MillenniumOperator : DayPart<MillenniumOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return (YearOperator::OfDay(day) + 999) / 1000;
    }
=======
  struct MillenniumOperator {
    static constexpr std::string_view kUnits = "millennium";
>>>>>>> origin/main

    // See the century comment
    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return PeriodOfYear<1000>(day.YearDay().year);
    }
    static int64_t Of(interval_t input) {
      return input.months / Interval::MONTHS_PER_MILLENIUM;
    }
    static int64_t Of(dtime_ns_t) {
      ThrowUnitsNotRecognized("\"time\"", YearOperator::kUnits);
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, MillenniumOperator>(
        input.child_stats);
    }
  };

<<<<<<< HEAD
  struct QuarterOperator : DayPart<QuarterOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return irs::civil::QuarterOf(MonthOperator::OfDay(day));
    }

    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return (Date::ExtractMonth(input) - 1) / Interval::MONTHS_PER_QUARTER + 1;
=======
  struct QuarterOperator {
    static constexpr std::string_view kUnits = "quarter";

    template<typename TR>
    static TR QuarterFromMonth(TR mm) {
      return (mm - 1) / Interval::MONTHS_PER_QUARTER + 1;
    }

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return QuarterFromMonth(day.Month());
    }
    static int64_t Of(interval_t input) {
      return MonthOperator::Of(input) / Interval::MONTHS_PER_QUARTER + 1;
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      // min/max of quarter operator is [1, 4]
      return PropagatePartWithinParentStatistics<1, 4, T, QuarterOperator,
                                                 YearOperator>(
        input.child_stats);
    }
  };

<<<<<<< HEAD
  struct DayOfWeekOperator : DayPart<DayOfWeekOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return irs::civil::IsoWeekday(day) % 7;
    }

    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return Date::ExtractISODayOfTheWeek(input) % 7;
=======
  struct DayOfWeekOperator {
    static constexpr std::string_view kUnits = "dow";

    template<typename TR>
    static TR DayOfWeekFromISO(TR isodow) {
      // day of the week (Sunday = 0, Saturday = 6)
      // turn sunday into 0 by doing mod 7
      return isodow % 7;
    }

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return DayOfWeekFromISO(day.IsoWeekday());
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateSimpleDatePartStatistics<0, 6, T>(input.child_stats);
    }
  };

<<<<<<< HEAD
  struct ISODayOfWeekOperator : DayPart<ISODayOfWeekOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return irs::civil::IsoWeekday(day);
    }

    template<typename TA, typename TR>
    static TR Operation(TA input) {
=======
  struct ISODayOfWeekOperator {
    static constexpr std::string_view kUnits = "isodow";

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
>>>>>>> origin/main
      // isodow (Monday = 1, Sunday = 7)
      return day.IsoWeekday();
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateSimpleDatePartStatistics<1, 7, T>(input.child_stats);
    }
  };

<<<<<<< HEAD
  struct DayOfYearOperator : DayPart<DayOfYearOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return irs::civil::SplitDay(day).CalendarDayOfYear();
    }

    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return Date::ExtractDayOfTheYear(input);
=======
  struct DayOfYearOperator {
    static constexpr std::string_view kUnits = "doy";

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return day.YearDay().day;
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<1, 366, T, DayOfYearOperator,
                                                 YearOperator>(
        input.child_stats);
    }
  };

<<<<<<< HEAD
  struct WeekOperator : DayPart<WeekOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return irs::civil::WeekOfDay(
        DayOfYearOperator::OfDay(irs::civil::ThursdayOfWeek(day)));
    }

    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return Date::ExtractISOWeekNumber(input);
=======
  struct WeekOperator {
    static constexpr std::string_view kUnits = "week";

    static uint32_t WeekFromThursday(uint32_t day_of_year) {
      return (day_of_year + 6) / 7;
    }

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return WeekFromThursday(day.Thursday().YearDay().day);
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<1, 53, T, WeekOperator,
                                                 ISOYearOperator>(
        input.child_stats);
    }
  };

<<<<<<< HEAD
  struct ISOYearOperator : DayPart<ISOYearOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      return YearOperator::OfDay(irs::civil::ThursdayOfWeek(day));
    }

    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return Date::FromAstronomicalYear(Date::ExtractISOYearNumber(input));
=======
  struct ISOYearOperator {
    static constexpr std::string_view kUnits = "isoyear";

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return PeriodOfYear<1>(day.Thursday().YearDay().year);
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, ISOYearOperator>(input.child_stats);
    }
  };

<<<<<<< HEAD
  struct YearWeekOperator : DayPart<YearWeekOperator> {
    IRS_FORCE_INLINE static uint32_t OfDay(uint32_t day) {
      const auto thursday =
        irs::civil::SplitDay(irs::civil::ThursdayOfWeek(day));
      return thursday.CalendarYear() * 100 +
             irs::civil::WeekOfDay(thursday.CalendarDayOfYear());
    }
=======
  struct YearWeekOperator {
    static constexpr std::string_view kUnits = "yearweek";
>>>>>>> origin/main

    template<typename TR>
    static TR YearWeekFromParts(TR yyyy, TR ww) {
      return yyyy * 100 + ((yyyy > 0) ? ww : -ww);
    }

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      const auto thursday = day.Thursday().YearDay();
      return YearWeekFromParts<int64_t>(
        PeriodOfYear<1>(thursday.year),
        WeekOperator::WeekFromThursday(thursday.day));
    }
    static int64_t Of(interval_t) {
      ThrowUnitsNotRecognized("interval", WeekOperator::kUnits);
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      auto result =
        PropagateDatePartStatistics<T, YearWeekOperator>(input.child_stats);
      return result && NumericStats::GetMin<int64_t>(*result) > 0
               ? std::move(result)
               : nullptr;
    }
  };

  struct EpochNanosecondsOperator {
    static int64_t Of(date_t input) {
      int64_t result;
      if (!TryOf(input, result)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                        ERR_MSG("Could not convert DATE (",
                                Date::ToString(input), ") to nanoseconds"));
      }
      return result;
    }
    static int64_t Of(timestamp_t input) {
      int64_t result;
      if (!TryOf(input, result)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
          ERR_MSG("Could not convert Timestamp(US) to Timestamp(NS)"));
      }
      return result;
    }
    static int64_t Of(timestamp_ns_t input) {
      return Timestamp::GetEpochNanoSeconds(input);
    }
    static int64_t Of(interval_t input) {
      return Interval::GetNanoseconds(input);
    }
    static int64_t Of(dtime_t input) {
      return input.value * Interval::NANOS_PER_MICRO;
    }
    static int64_t Of(dtime_ns_t input) { return input.value; }
    static int64_t Of(dtime_tz_t input) {
      return Of(dtime_t(input.utc_micros()));
    }

    //! Returns false instead of throwing when the result does not fit
    //! (for the types that can overflow)
    static bool TryOf(date_t input, int64_t& result) {
      D_ASSERT(input.IsFinite());
      return TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
        input.days, Interval::MICROS_PER_DAY * 1000, result);
    }
    static bool TryOf(timestamp_t input, int64_t& result) {
      D_ASSERT(input.IsFinite());
      return Timestamp::TryGetEpochNanoSeconds(input, result);
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, EpochNanosecondsOperator>(
        input.child_stats);
    }
  };

  struct EpochMicrosecondsOperator {
    static int64_t Of(date_t input) {
      int64_t result;
      if (!TryOf(input, result)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                        ERR_MSG("Could not convert DATE (",
                                Date::ToString(input), ") to microseconds"));
      }
      return result;
    }
    static int64_t Of(timestamp_t input) {
      return Timestamp::GetEpochMicroSeconds(input);
    }
    static int64_t Of(interval_t input) { return Interval::GetMicro(input); }
    static int64_t Of(dtime_t input) { return input.value; }
    static int64_t Of(dtime_tz_t input) { return input.utc_micros(); }

    //! Returns false instead of throwing when the result does not fit
    //! (for the types that can overflow)
    static bool TryOf(date_t input, int64_t& result) {
      return TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
        input.days, Interval::MICROS_PER_DAY, result);
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, EpochMicrosecondsOperator>(
        input.child_stats);
    }
  };

  struct EpochMillisOperator {
    static int64_t Of(date_t input) { return Date::EpochMilliseconds(input); }
    static int64_t Of(timestamp_t input) {
      D_ASSERT(input.IsFinite());
      return CoarsenTimestamp::Round<timestamp_t, timestamp_ms_t>(input).value;
    }
    static int64_t Of(interval_t input) { return Interval::GetMilli(input); }
    static int64_t Of(dtime_t input) {
      return input.value / Interval::MICROS_PER_MSEC;
    }
    static int64_t Of(dtime_tz_t input) {
      return Of(dtime_t(input.utc_micros()));
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, EpochMillisOperator>(
        input.child_stats);
    }

    static void Inverse(DataChunk& input, ExpressionState& state,
                        Vector& result) {
      D_ASSERT(input.ColumnCount() == 1);

      UnaryExecutor::Execute<int64_t, timestamp_t>(
        input.data[0], result, [&](int64_t input) {
          return Timestamp::FromEpochMsPossiblyInfinite(input);
        });
    }
  };

  struct NanosecondsOperator {
    template<typename TA>
    static int64_t Of(TA input) {
      return Extract<MicrosecondsOperator, int64_t>(input) *
             Interval::NANOS_PER_MICRO;
    }
    static int64_t Of(timestamp_ns_t input) {
      if (!input.IsFinite()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                        ERR_MSG("Can't get nanoseconds of infinite TIMESTAMP"));
      }
      date_t date;
      dtime_t time;
      int32_t nanos;
      Timestamp::Convert(input, date, time, nanos);
      // remove everything but the second & nanosecond part
      return (time.value % Interval::MICROS_PER_MINUTE) *
               Interval::NANOS_PER_MICRO +
             nanos;
    }
    static int64_t Of(dtime_ns_t input) {
      return input.value % Interval::NANOS_PER_MINUTE;
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<
        0, 59999999999, T, NanosecondsOperator, DayHourMinuteParentOperator>(
        input.child_stats);
    }
  };

<<<<<<< HEAD
  struct MicrosecondsOperator : TimePart<Interval::MICROS_PER_MINUTE, 1> {
    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return 0;
=======
  struct MicrosecondsOperator {
    // remove everything but the second & microsecond part
    static int64_t Of(date_t) { return 0; }
    static int64_t Of(timestamp_t input) {
      D_ASSERT(input.IsFinite());
      return FloorRemainder<Interval::MICROS_PER_MINUTE>(input.value);
    }
    static int64_t Of(interval_t input) {
      return input.micros % Interval::MICROS_PER_MINUTE;
    }
    static int64_t Of(dtime_t input) {
      return input.value % Interval::MICROS_PER_MINUTE;
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<
        0, 59999999, T, MicrosecondsOperator, DayHourMinuteParentOperator>(
        input.child_stats);
    }
  };

<<<<<<< HEAD
  struct MillisecondsOperator
    : TimePart<Interval::MICROS_PER_MINUTE, Interval::MICROS_PER_MSEC> {
    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return 0;
=======
  struct MillisecondsOperator {
    template<typename TA>
    static int64_t Of(TA input) {
      return Extract<MicrosecondsOperator, int64_t>(input) /
             Interval::MICROS_PER_MSEC;
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<
        0, 59999, T, MillisecondsOperator, DayHourMinuteParentOperator>(
        input.child_stats);
    }
  };

<<<<<<< HEAD
  struct SecondsOperator
    : TimePart<Interval::MICROS_PER_MINUTE, Interval::MICROS_PER_SEC> {
    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return 0;
=======
  struct SecondsOperator {
    template<typename TA>
    static int64_t Of(TA input) {
      return Extract<MicrosecondsOperator, int64_t>(input) /
             Interval::MICROS_PER_SEC;
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<0, 59, T, SecondsOperator,
                                                 DayHourMinuteParentOperator>(
        input.child_stats);
    }
  };

<<<<<<< HEAD
  struct MinutesOperator
    : TimePart<Interval::MICROS_PER_HOUR, Interval::MICROS_PER_MINUTE> {
    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return 0;
=======
  struct MinutesOperator {
    // remove the hour part, and truncate to minutes
    static int64_t Of(date_t) { return 0; }
    static int64_t Of(timestamp_t input) {
      D_ASSERT(input.IsFinite());
      return FloorRemainder<Interval::MICROS_PER_HOUR>(input.value) /
             Interval::MICROS_PER_MINUTE;
    }
    static int64_t Of(interval_t input) {
      return (input.micros % Interval::MICROS_PER_HOUR) /
             Interval::MICROS_PER_MINUTE;
    }
    static int64_t Of(dtime_t input) {
      return (input.value % Interval::MICROS_PER_HOUR) /
             Interval::MICROS_PER_MINUTE;
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<0, 59, T, MinutesOperator,
                                                 DayHourParentOperator>(
        input.child_stats);
    }
  };

<<<<<<< HEAD
  struct HoursOperator
    : TimePart<Interval::MICROS_PER_DAY, Interval::MICROS_PER_HOUR> {
    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return 0;
=======
  struct HoursOperator {
    static int64_t Of(date_t) { return 0; }
    static int64_t Of(timestamp_t input) {
      D_ASSERT(input.IsFinite());
      return FloorRemainder<Interval::MICROS_PER_DAY>(input.value) /
             Interval::MICROS_PER_HOUR;
    }
    static int64_t Of(interval_t input) {
      return input.micros / Interval::MICROS_PER_HOUR;
    }
    static int64_t Of(dtime_t input) {
      return input.value / Interval::MICROS_PER_HOUR;
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<0, 24, T, HoursOperator,
                                                 DayParentOperator>(
        input.child_stats);
    }
  };

  //! Identifies the day containing the input, used as the parent period for
  //! hour statistics
  struct DayParentOperator {
    static int64_t Of(date_t input) { return input.days; }
    // a time-of-day value always lies within a single day
    static int64_t Of(dtime_t) { return 0; }
    // TIME_TZ parts are not monotone under its UTC-based ordering, so only
    // identical values share a parent
    static int64_t Of(dtime_tz_t input) {
      return NumericCast<int64_t>(input.bits);
    }
  };

  //! Identifies the hour containing the input, used as the parent period for
  //! minute statistics
  struct DayHourParentOperator {
    template<typename TA>
    static int64_t Of(TA input) {
      return Extract<DayParentOperator, int64_t>(input) * 24 +
             Extract<HoursOperator, int64_t>(input);
    }
    static int64_t Of(dtime_tz_t input) { return DayParentOperator::Of(input); }
  };

  //! Identifies the minute containing the input, used as the parent period for
  //! second statistics
  struct DayHourMinuteParentOperator {
    template<typename TA>
    static int64_t Of(TA input) {
      return DayHourParentOperator::Of(input) * 60 +
             Extract<MinutesOperator, int64_t>(input);
    }
    static int64_t Of(dtime_tz_t input) { return DayParentOperator::Of(input); }
    static int64_t Of(timestamp_ns_t input) {
      date_t date;
      dtime_t time;
      int32_t nanos;
      Timestamp::Convert(input, date, time, nanos);
      return int64_t(date.days) * 24 * 60 +
             time.value / Interval::MICROS_PER_MINUTE;
    }
  };

  struct EpochOperator {
<<<<<<< HEAD
    static double Seconds(timestamp_t input) {
      return static_cast<double>(input.value) / Interval::MICROS_PER_SEC;
    }

    static bool Batch(const timestamp_t* input, idx_t count, double* result) {
      bool finite = true;
      for (idx_t row = 0; row < count; row++) {
        finite &= input[row].IsFinite();
      }
      if (!finite) {
        return false;
      }
      for (idx_t row = 0; row < count; row++) {
        result[row] = Seconds(input[row]);
      }
      return true;
    }

    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return TR(Date::Epoch(input));
=======
    static double Of(date_t input) { return double(Date::Epoch(input)); }
    static double Of(timestamp_t input) {
      D_ASSERT(input.IsFinite());
      return double(Timestamp::GetEpochMicroSeconds(input)) /
             double(Interval::MICROS_PER_SEC);
    }
    static double Of(ZonedTimestamp input) { return Of(input.instant); }
    static double Of(interval_t input) {
      int64_t interval_years = input.months / Interval::MONTHS_PER_YEAR;
      int64_t interval_days;
      interval_days = Interval::DAYS_PER_YEAR * interval_years;
      interval_days +=
        Interval::DAYS_PER_MONTH * (input.months % Interval::MONTHS_PER_YEAR);
      interval_days += input.days;
      int64_t interval_epoch;
      interval_epoch = interval_days * Interval::SECS_PER_DAY;
      // we add 0.25 days per year to sort of account for leap days
      interval_epoch += interval_years * (Interval::SECS_PER_DAY / 4);
      return double(interval_epoch) +
             double(input.micros) / double(Interval::MICROS_PER_SEC);
    }
    static double Of(dtime_t input) {
      return double(input.value) / double(Interval::MICROS_PER_SEC);
    }
    static double Of(dtime_tz_t input) {
      return double(input.utc_micros()) / double(Interval::MICROS_PER_SEC);
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, EpochOperator, double>(
        input.child_stats, LogicalType::DOUBLE);
    }
  };

  struct EraOperator {
<<<<<<< HEAD
    template<typename TA, typename TR>
    static TR Operation(TA input) {
      return Date::ExtractYear(input) > 0 ? 1 : 0;
=======
    static constexpr std::string_view kUnits = "era";

    template<typename TR>
    static TR EraFromYear(TR yyyy) {
      return yyyy > 0 ? 1 : 0;
    }

    template<typename DAY>
    IRS_FORCE_INLINE static int64_t OfDay(DAY day) {
      return EraFromYear(day.YearDay().year);
>>>>>>> origin/main
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateSimpleDatePartStatistics<0, 1, T>(input.child_stats);
    }
  };

  struct TimezoneOperator {
    static constexpr std::string_view kUnits = "timezone";

    static int64_t Of(date_t) { ThrowUnitsNotRecognized("\"date\"", kUnits); }
    // Regular timestamps are UTC.
    static int64_t Of(timestamp_t) { return 0; }
    static int64_t Of(ZonedTimestamp input) {
      return input.offset / Interval::MICROS_PER_SEC;
    }
    static int64_t Of(interval_t) {
      ThrowUnitsNotRecognized("\"interval\"", kUnits);
    }
    static int64_t Of(dtime_t) { return 0; }
    static int64_t Of(dtime_tz_t input) { return input.offset(); }

    template<typename TA, typename TB, typename TR>
    static TR Operation(TA interval, TB timetz) {
      auto offset = interval.micros / Interval::MICROS_PER_SEC;
      if (offset < dtime_tz_t::MIN_OFFSET || offset > dtime_tz_t::MAX_OFFSET) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE),
                        ERR_MSG("Timezone offset out of range: ",
                                Interval::ToString(interval)));
      }
      auto time = Time::NormalizeTimeTZ(timetz);
      date_t date(0);
      time = Interval::Add(time, interval, date);
      return TR(time, UnsafeNumericCast<int32_t>(offset));
    }

    template<typename TA, typename TB, typename TR>
    static void BinaryFunction(DataChunk& input, ExpressionState& state,
                               Vector& result) {
      D_ASSERT(input.ColumnCount() == 2);
      const auto& offset = input.data[0];
      const auto& timetz = input.data[1];

      BinaryExecutor::Execute<TA, TB, TR>(
        offset, timetz, result, [](TA interval, TB time) {
          return TimezoneOperator::Operation<TA, TB, TR>(interval, time);
        });
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateSimpleDatePartStatistics<0, 0, T>(input.child_stats);
    }
  };

  struct TimezoneHourOperator {
    static constexpr std::string_view kUnits = "timezone_hour";

    static int64_t Of(date_t) { ThrowUnitsNotRecognized("\"date\"", kUnits); }
    // Regular timestamps are UTC.
    static int64_t Of(timestamp_t) { return 0; }
    static int64_t Of(ZonedTimestamp input) {
      return input.offset / Interval::MICROS_PER_HOUR;
    }
    static int64_t Of(interval_t) {
      ThrowUnitsNotRecognized("\"interval\"", kUnits);
    }
    static int64_t Of(dtime_t) { return 0; }
    static int64_t Of(dtime_tz_t input) {
      return input.offset() / Interval::SECS_PER_HOUR;
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateSimpleDatePartStatistics<0, 0, T>(input.child_stats);
    }
  };

  struct TimezoneMinuteOperator {
    static constexpr std::string_view kUnits = "timezone_minute";

    static int64_t Of(date_t) { ThrowUnitsNotRecognized("\"date\"", kUnits); }
    // Regular timestamps are UTC.
    static int64_t Of(timestamp_t) { return 0; }
    static int64_t Of(ZonedTimestamp input) {
      return (input.offset % Interval::MICROS_PER_HOUR) /
             Interval::MICROS_PER_MINUTE;
    }
    static int64_t Of(interval_t) {
      ThrowUnitsNotRecognized("\"interval\"", kUnits);
    }
    static int64_t Of(dtime_t) { return 0; }
    static int64_t Of(dtime_tz_t input) {
      return (input.offset() / Interval::SECS_PER_MINUTE) %
             Interval::MINS_PER_HOUR;
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateSimpleDatePartStatistics<0, 0, T>(input.child_stats);
    }
  };

  struct JulianDayOperator {
    static constexpr std::string_view kUnits = "julian";

    static double Of(date_t input) {
      return double(Date::ExtractJulianDay(input));
    }
    static double Of(timestamp_t input) {
      return Timestamp::GetJulianDay(input);
    }
    static double Of(ZonedTimestamp input) {
      return double(input.time.value) / Interval::MICROS_PER_DAY +
             double(Date::ExtractJulianDay(input.date));
    }
    static double Of(interval_t) {
      ThrowUnitsNotRecognized("\"interval\"", kUnits);
    }
    static double Of(dtime_ns_t) {
      ThrowUnitsNotRecognized("\"time_ns\"", kUnits);
    }
    static double Of(dtime_tz_t) {
      ThrowUnitsNotRecognized("\"time_tz\"", kUnits);
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, JulianDayOperator, double>(
        input.child_stats, LogicalType::DOUBLE);
    }
  };
<<<<<<< HEAD
};

template<>
int64_t DatePart::YearOperator::Operation(timestamp_t input) {
  return YearOperator::Operation<date_t, int64_t>(Timestamp::GetDate(input));
}

template<>
int64_t DatePart::YearOperator::Operation(interval_t input) {
  return input.months / Interval::MONTHS_PER_YEAR;
}

template<>
int64_t DatePart::YearOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"year\" not recognized"));
}

template<>
int64_t DatePart::YearOperator::Operation(dtime_ns_t input) {
  return YearOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::YearOperator::Operation(dtime_tz_t input) {
  return YearOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::MonthOperator::Operation(timestamp_t input) {
  return MonthOperator::Operation<date_t, int64_t>(Timestamp::GetDate(input));
}

template<>
int64_t DatePart::MonthOperator::Operation(interval_t input) {
  return input.months % Interval::MONTHS_PER_YEAR;
}

template<>
int64_t DatePart::MonthOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"month\" not recognized"));
}

template<>
int64_t DatePart::MonthOperator::Operation(dtime_ns_t input) {
  return MonthOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::MonthOperator::Operation(dtime_tz_t input) {
  return MonthOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::DayOperator::Operation(timestamp_t input) {
  return DayOperator::Operation<date_t, int64_t>(Timestamp::GetDate(input));
}

template<>
int64_t DatePart::DayOperator::Operation(interval_t input) {
  return input.days;
}

template<>
int64_t DatePart::DayOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"day\" not recognized"));
}

template<>
int64_t DatePart::DayOperator::Operation(dtime_ns_t input) {
  return DayOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::DayOperator::Operation(dtime_tz_t input) {
  return DayOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::DecadeOperator::Operation(interval_t input) {
  return input.months / Interval::MONTHS_PER_DECADE;
}

template<>
int64_t DatePart::DecadeOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"decade\" not recognized"));
}

template<>
int64_t DatePart::DecadeOperator::Operation(dtime_tz_t input) {
  return DecadeOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::CenturyOperator::Operation(interval_t input) {
  return input.months / Interval::MONTHS_PER_CENTURY;
}

template<>
int64_t DatePart::CenturyOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"century\" not recognized"));
}

template<>
int64_t DatePart::CenturyOperator::Operation(dtime_tz_t input) {
  return CenturyOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::MillenniumOperator::Operation(interval_t input) {
  return input.months / Interval::MONTHS_PER_MILLENIUM;
}

template<>
int64_t DatePart::MillenniumOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"millennium\" not recognized"));
}

template<>
int64_t DatePart::MillenniumOperator::Operation(dtime_tz_t input) {
  return MillenniumOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::QuarterOperator::Operation(timestamp_t input) {
  return QuarterOperator::Operation<date_t, int64_t>(Timestamp::GetDate(input));
}

template<>
int64_t DatePart::QuarterOperator::Operation(interval_t input) {
  return MonthOperator::Operation<interval_t, int64_t>(input) /
           Interval::MONTHS_PER_QUARTER +
         1;
}

template<>
int64_t DatePart::QuarterOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"quarter\" not recognized"));
}

template<>
int64_t DatePart::QuarterOperator::Operation(dtime_ns_t input) {
  return QuarterOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::QuarterOperator::Operation(dtime_tz_t input) {
  return QuarterOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::DayOfWeekOperator::Operation(timestamp_t input) {
  return DayOfWeekOperator::Operation<date_t, int64_t>(
    Timestamp::GetDate(input));
}

template<>
int64_t DatePart::DayOfWeekOperator::Operation(interval_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("interval units \"dow\" not recognized"));
}

template<>
int64_t DatePart::DayOfWeekOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"dow\" not recognized"));
}

template<>
int64_t DatePart::DayOfWeekOperator::Operation(dtime_ns_t input) {
  return DayOfWeekOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::DayOfWeekOperator::Operation(dtime_tz_t input) {
  return DayOfWeekOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::ISODayOfWeekOperator::Operation(timestamp_t input) {
  return ISODayOfWeekOperator::Operation<date_t, int64_t>(
    Timestamp::GetDate(input));
}

template<>
int64_t DatePart::ISODayOfWeekOperator::Operation(interval_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("interval units \"isodow\" not recognized"));
}

template<>
int64_t DatePart::ISODayOfWeekOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"isodow\" not recognized"));
}

template<>
int64_t DatePart::ISODayOfWeekOperator::Operation(dtime_ns_t input) {
  return ISODayOfWeekOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::ISODayOfWeekOperator::Operation(dtime_tz_t input) {
  return ISODayOfWeekOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::DayOfYearOperator::Operation(timestamp_t input) {
  return DayOfYearOperator::Operation<date_t, int64_t>(
    Timestamp::GetDate(input));
}

template<>
int64_t DatePart::DayOfYearOperator::Operation(interval_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("interval units \"doy\" not recognized"));
}

template<>
int64_t DatePart::DayOfYearOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"doy\" not recognized"));
}

template<>
int64_t DatePart::DayOfYearOperator::Operation(dtime_ns_t input) {
  return DayOfYearOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::DayOfYearOperator::Operation(dtime_tz_t input) {
  return DayOfYearOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::WeekOperator::Operation(timestamp_t input) {
  return WeekOperator::Operation<date_t, int64_t>(Timestamp::GetDate(input));
}

template<>
int64_t DatePart::WeekOperator::Operation(interval_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("interval units \"week\" not recognized"));
}

template<>
int64_t DatePart::WeekOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"week\" not recognized"));
}

template<>
int64_t DatePart::WeekOperator::Operation(dtime_ns_t input) {
  return WeekOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::WeekOperator::Operation(dtime_tz_t input) {
  return WeekOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::ISOYearOperator::Operation(timestamp_t input) {
  return ISOYearOperator::Operation<date_t, int64_t>(Timestamp::GetDate(input));
}

template<>
int64_t DatePart::ISOYearOperator::Operation(interval_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("interval units \"isoyear\" not recognized"));
}

template<>
int64_t DatePart::ISOYearOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"isoyear\" not recognized"));
}

template<>
int64_t DatePart::ISOYearOperator::Operation(dtime_ns_t input) {
  return ISOYearOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::ISOYearOperator::Operation(dtime_tz_t input) {
  return ISOYearOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::YearWeekOperator::Operation(timestamp_t input) {
  return YearWeekOperator::Operation<date_t, int64_t>(
    Timestamp::GetDate(input));
}

template<>
int64_t DatePart::YearWeekOperator::Operation(interval_t input) {
  const auto yyyy = YearOperator::Operation<interval_t, int64_t>(input);
  const auto ww = WeekOperator::Operation<interval_t, int64_t>(input);
  return YearWeekOperator::YearWeekFromParts<int64_t>(yyyy, ww);
}

template<>
int64_t DatePart::YearWeekOperator::Operation(dtime_t input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("\"time\" units \"yearweek\" not recognized"));
}

template<>
int64_t DatePart::YearWeekOperator::Operation(dtime_ns_t input) {
  return YearWeekOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::YearWeekOperator::Operation(dtime_tz_t input) {
  return YearWeekOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
bool DatePart::EpochNanosecondsOperator::TryOperation(timestamp_t input,
                                                      int64_t& result) {
  D_ASSERT(input.IsFinite());
  return Timestamp::TryGetEpochNanoSeconds(input, result);
}

template<>
bool DatePart::EpochNanosecondsOperator::TryOperation(date_t input,
                                                      int64_t& result) {
  D_ASSERT(input.IsFinite());
  return TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
    input.days, Interval::MICROS_PER_DAY * 1000, result);
}

template<>
int64_t DatePart::EpochNanosecondsOperator::Operation(timestamp_t input) {
  int64_t result;
  if (!TryOperation<timestamp_t, int64_t>(input, result)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
      ERR_MSG("Could not convert Timestamp(US) to Timestamp(NS)"));
  }
  return result;
}

template<>
int64_t DatePart::EpochNanosecondsOperator::Operation(date_t input) {
  int64_t result;
  if (!TryOperation<date_t, int64_t>(input, result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert DATE (", Date::ToString(input),
                            ") to nanoseconds"));
  }
  return result;
}

template<>
int64_t DatePart::EpochNanosecondsOperator::Operation(interval_t input) {
  return Interval::GetNanoseconds(input);
}

template<>
int64_t DatePart::EpochNanosecondsOperator::Operation(dtime_t input) {
  return input.value * Interval::NANOS_PER_MICRO;
}

template<>
int64_t DatePart::EpochNanosecondsOperator::Operation(dtime_ns_t input) {
  return input.value;
}

template<>
int64_t DatePart::EpochNanosecondsOperator::Operation(dtime_tz_t input) {
  return DatePart::EpochNanosecondsOperator::Operation<dtime_t, int64_t>(
    dtime_t(input.utc_micros()));
}

template<>
bool DatePart::EpochMicrosecondsOperator::TryOperation(date_t input,
                                                       int64_t& result) {
  return TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
    input.days, Interval::MICROS_PER_DAY, result);
}

template<>
int64_t DatePart::EpochMicrosecondsOperator::Operation(date_t input) {
  int64_t result;
  if (!TryOperation<date_t, int64_t>(input, result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert DATE (", Date::ToString(input),
                            ") to microseconds"));
  }
  return result;
}

template<>
int64_t DatePart::EpochMicrosecondsOperator::Operation(interval_t input) {
  return Interval::GetMicro(input);
}

template<>
int64_t DatePart::EpochMillisOperator::Operation(timestamp_t input) {
  D_ASSERT(input.IsFinite());
  return CoarsenTimestamp::Round<timestamp_t, timestamp_ms_t>(input).value;
}

template<>
int64_t DatePart::EpochMicrosecondsOperator::Operation(dtime_t input) {
  return input.value;
}

template<>
int64_t DatePart::EpochMicrosecondsOperator::Operation(dtime_ns_t input) {
  return DatePart::EpochMicrosecondsOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::EpochMicrosecondsOperator::Operation(dtime_tz_t input) {
  return input.utc_micros();
}

template<>
int64_t DatePart::EpochMillisOperator::Operation(date_t input) {
  return Date::EpochMilliseconds(input);
}

template<>
int64_t DatePart::EpochMillisOperator::Operation(interval_t input) {
  return Interval::GetMilli(input);
}

template<>
int64_t DatePart::EpochMillisOperator::Operation(dtime_t input) {
  return input.value / Interval::MICROS_PER_MSEC;
}

template<>
int64_t DatePart::EpochMillisOperator::Operation(dtime_tz_t input) {
  return DatePart::EpochMillisOperator::Operation<dtime_t, int64_t>(
    dtime_t(input.utc_micros()));
}

template<>
int64_t DatePart::NanosecondsOperator::Operation(timestamp_ns_t input) {
  if (!input.IsFinite()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Can't get nanoseconds of infinite TIMESTAMP"));
  }
  date_t date;
  dtime_t time;
  int32_t nanos;
  Timestamp::Convert(input, date, time, nanos);
  // remove everything but the second & nanosecond part
  return (time.value % Interval::MICROS_PER_MINUTE) *
           Interval::NANOS_PER_MICRO +
         nanos;
}

template<>
int64_t DatePart::NanosecondsOperator::Operation(dtime_ns_t input) {
  return input.value % Interval::NANOS_PER_MINUTE;
}

template<int64_t UNIT>
inline int64_t FloorRemainder(int64_t value) {
  const auto remainder = value % UNIT;
  return remainder < 0 ? remainder + UNIT : remainder;
}

template<>
int64_t DatePart::MicrosecondsOperator::Operation(timestamp_t input) {
  D_ASSERT(input.IsFinite());
  return FloorRemainder<Interval::MICROS_PER_MINUTE>(input.value);
}

template<>
int64_t DatePart::MicrosecondsOperator::Operation(interval_t input) {
  // remove everything but the second & microsecond part
  return input.micros % Interval::MICROS_PER_MINUTE;
}

template<>
int64_t DatePart::MicrosecondsOperator::Operation(dtime_t input) {
  // remove everything but the second & microsecond part
  return input.value % Interval::MICROS_PER_MINUTE;
}

template<>
int64_t DatePart::MicrosecondsOperator::Operation(dtime_ns_t input) {
  return DatePart::MicrosecondsOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::MicrosecondsOperator::Operation(dtime_tz_t input) {
  return DatePart::MicrosecondsOperator::Operation<dtime_t, int64_t>(
    input.time());
}

template<>
int64_t DatePart::MillisecondsOperator::Operation(timestamp_t input) {
  D_ASSERT(input.IsFinite());
  return MicrosecondsOperator::Operation<timestamp_t, int64_t>(input) /
         Interval::MICROS_PER_MSEC;
}

template<>
int64_t DatePart::MillisecondsOperator::Operation(interval_t input) {
  return MicrosecondsOperator::Operation<interval_t, int64_t>(input) /
         Interval::MICROS_PER_MSEC;
}

template<>
int64_t DatePart::MillisecondsOperator::Operation(dtime_t input) {
  return MicrosecondsOperator::Operation<dtime_t, int64_t>(input) /
         Interval::MICROS_PER_MSEC;
}

template<>
int64_t DatePart::MillisecondsOperator::Operation(dtime_ns_t input) {
  return MillisecondsOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::MillisecondsOperator::Operation(dtime_tz_t input) {
  return DatePart::MillisecondsOperator::Operation<dtime_t, int64_t>(
    input.time());
}

template<>
int64_t DatePart::SecondsOperator::Operation(timestamp_t input) {
  D_ASSERT(input.IsFinite());
  return MicrosecondsOperator::Operation<timestamp_t, int64_t>(input) /
         Interval::MICROS_PER_SEC;
}

template<>
int64_t DatePart::SecondsOperator::Operation(interval_t input) {
  return MicrosecondsOperator::Operation<interval_t, int64_t>(input) /
         Interval::MICROS_PER_SEC;
}

template<>
int64_t DatePart::SecondsOperator::Operation(dtime_t input) {
  return MicrosecondsOperator::Operation<dtime_t, int64_t>(input) /
         Interval::MICROS_PER_SEC;
}

template<>
int64_t DatePart::SecondsOperator::Operation(dtime_ns_t input) {
  return SecondsOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::SecondsOperator::Operation(dtime_tz_t input) {
  return DatePart::SecondsOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::MinutesOperator::Operation(timestamp_t input) {
  D_ASSERT(input.IsFinite());
  return FloorRemainder<Interval::MICROS_PER_HOUR>(input.value) /
         Interval::MICROS_PER_MINUTE;
}

template<>
int64_t DatePart::MinutesOperator::Operation(interval_t input) {
  // remove the hour part, and truncate to minutes
  return (input.micros % Interval::MICROS_PER_HOUR) /
         Interval::MICROS_PER_MINUTE;
}

template<>
int64_t DatePart::MinutesOperator::Operation(dtime_t input) {
  // remove the hour part, and truncate to minutes
  return (input.value % Interval::MICROS_PER_HOUR) /
         Interval::MICROS_PER_MINUTE;
}

template<>
int64_t DatePart::MinutesOperator::Operation(dtime_ns_t input) {
  return MinutesOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::MinutesOperator::Operation(dtime_tz_t input) {
  return DatePart::MinutesOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::HoursOperator::Operation(timestamp_t input) {
  D_ASSERT(input.IsFinite());
  return FloorRemainder<Interval::MICROS_PER_DAY>(input.value) /
         Interval::MICROS_PER_HOUR;
}

template<>
int64_t DatePart::HoursOperator::Operation(interval_t input) {
  return input.micros / Interval::MICROS_PER_HOUR;
}

template<>
int64_t DatePart::HoursOperator::Operation(dtime_t input) {
  return input.value / Interval::MICROS_PER_HOUR;
}

template<>
int64_t DatePart::HoursOperator::Operation(dtime_ns_t input) {
  return HoursOperator::Operation<dtime_t, int64_t>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
int64_t DatePart::HoursOperator::Operation(dtime_tz_t input) {
  return DatePart::HoursOperator::Operation<dtime_t, int64_t>(input.time());
}

template<>
int64_t DatePart::DayParentOperator::Operation(date_t input) {
  return input.days;
}

template<>
int64_t DatePart::DayParentOperator::Operation(timestamp_t input) {
  return Timestamp::GetDate(input).days;
}

// a time-of-day value always lies within a single day
template<>
int64_t DatePart::DayParentOperator::Operation(dtime_t input) {
  return 0;
}

template<>
int64_t DatePart::DayParentOperator::Operation(dtime_ns_t input) {
  return 0;
}

// TIME_TZ parts are not monotone under its UTC-based ordering, so only
// identical values share a parent
template<>
int64_t DatePart::DayParentOperator::Operation(dtime_tz_t input) {
  return NumericCast<int64_t>(input.bits);
}

template<>
int64_t DatePart::DayHourParentOperator::Operation(dtime_tz_t input) {
  return NumericCast<int64_t>(input.bits);
}

template<>
int64_t DatePart::DayHourMinuteParentOperator::Operation(dtime_tz_t input) {
  return NumericCast<int64_t>(input.bits);
}

template<>
int64_t DatePart::DayHourMinuteParentOperator::Operation(timestamp_ns_t input) {
  date_t date;
  dtime_t time;
  int32_t nanos;
  Timestamp::Convert(input, date, time, nanos);
  return int64_t(date.days) * 24 * 60 +
         time.value / Interval::MICROS_PER_MINUTE;
}

template<>
double DatePart::EpochOperator::Operation(timestamp_t input) {
  D_ASSERT(input.IsFinite());
  return Seconds(input);
}

template<>
double DatePart::EpochOperator::Operation(interval_t input) {
  int64_t interval_years = input.months / Interval::MONTHS_PER_YEAR;
  int64_t interval_days;
  interval_days = Interval::DAYS_PER_YEAR * interval_years;
  interval_days +=
    Interval::DAYS_PER_MONTH * (input.months % Interval::MONTHS_PER_YEAR);
  interval_days += input.days;
  int64_t interval_epoch;
  interval_epoch = interval_days * Interval::SECS_PER_DAY;
  // we add 0.25 days per year to sort of account for leap days
  interval_epoch += interval_years * (Interval::SECS_PER_DAY / 4);
  return double(interval_epoch) +
         double(input.micros) / double(Interval::MICROS_PER_SEC);
}

// TODO: We can't propagate interval statistics because we can't easily compare
// interval_t for order.
template<>
std::unique_ptr<BaseStatistics>
DatePart::EpochOperator::PropagateStatistics<interval_t>(
  ClientContext& context, FunctionStatisticsInput& input) {
  return nullptr;
}

template<>
double DatePart::EpochOperator::Operation(dtime_t input) {
  return double(input.value) / double(Interval::MICROS_PER_SEC);
}

template<>
double DatePart::EpochOperator::Operation(dtime_ns_t input) {
  return EpochOperator::Operation<dtime_t, double>(
    AsTime::Operation<dtime_ns_t, dtime_t>(input));
}

template<>
double DatePart::EpochOperator::Operation(dtime_tz_t input) {
  return double(input.utc_micros()) / double(Interval::MICROS_PER_SEC);
}

=======

  struct StructOperator {
    using part_codes_t = std::vector<DatePartSpecifier>;
    using part_mask_t = uint64_t;

    enum MaskBits : uint8_t {
      YMD = 1 << 0,
      DOW = 1 << 1,
      DOY = 1 << 2,
      EPOCH = 1 << 3,
      TIME = 1 << 4,
      ZONE = 1 << 5,
      ISO = 1 << 6,
      JD = 1 << 7,
    };

    static part_mask_t GetMask(std::span<const DatePartSpecifier> part_codes) {
      part_mask_t mask = 0;
      for (const auto& part_code : part_codes) {
        switch (part_code) {
          case DatePartSpecifier::YEAR:
          case DatePartSpecifier::MONTH:
          case DatePartSpecifier::DAY:
          case DatePartSpecifier::DECADE:
          case DatePartSpecifier::CENTURY:
          case DatePartSpecifier::MILLENNIUM:
          case DatePartSpecifier::QUARTER:
          case DatePartSpecifier::ERA:
            mask |= YMD;
            break;
          case DatePartSpecifier::YEARWEEK:
          case DatePartSpecifier::WEEK:
          case DatePartSpecifier::ISOYEAR:
            mask |= ISO;
            break;
          case DatePartSpecifier::DOW:
          case DatePartSpecifier::ISODOW:
            mask |= DOW;
            break;
          case DatePartSpecifier::DOY:
            mask |= DOY;
            break;
          case DatePartSpecifier::EPOCH:
            mask |= EPOCH;
            break;
          case DatePartSpecifier::JULIAN_DAY:
            mask |= JD;
            break;
          case DatePartSpecifier::MICROSECONDS:
          case DatePartSpecifier::MILLISECONDS:
          case DatePartSpecifier::SECOND:
          case DatePartSpecifier::MINUTE:
          case DatePartSpecifier::HOUR:
            mask |= TIME;
            break;
          case DatePartSpecifier::TIMEZONE:
          case DatePartSpecifier::TIMEZONE_HOUR:
          case DatePartSpecifier::TIMEZONE_MINUTE:
            mask |= ZONE;
            break;
          case DatePartSpecifier::INVALID:
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INTERNAL_ERROR),
              ERR_MSG("Invalid DatePartSpecifier for STRUCT mask!"));
        }
      }
      return mask;
    }

    template<typename P>
    static inline P HasPartValue(std::span<const P> part_values,
                                 DatePartSpecifier part) {
      auto idx = size_t(part);
      if (IsBigintDatepart(part)) {
        return part_values[idx - size_t(DatePartSpecifier::BEGIN_BIGINT)];
      } else {
        return part_values[idx - size_t(DatePartSpecifier::BEGIN_DOUBLE)];
      }
    }

    static inline void Operation(std::span<int64_t* const> bigint_values,
                                 std::span<double* const> double_values,
                                 const date_t& input, const idx_t idx,
                                 const part_mask_t mask) {
      int64_t* bigint_data;
      // YMD calculations
      int32_t yyyy = 1970;
      int32_t mm = 0;
      int32_t dd = 1;
      if (mask & YMD) {
        Date::Convert(input, yyyy, mm, dd);
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::YEAR);
        if (bigint_data) {
          bigint_data[idx] = PeriodOfYear<1>(yyyy);
        }
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::MONTH);
        if (bigint_data) {
          bigint_data[idx] = mm;
        }
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::DAY);
        if (bigint_data) {
          bigint_data[idx] = dd;
        }
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::DECADE);
        if (bigint_data) {
          bigint_data[idx] = DecadeOperator::DecadeOfYear(yyyy);
        }
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::CENTURY);
        if (bigint_data) {
          bigint_data[idx] = PeriodOfYear<100>(yyyy);
        }
        bigint_data =
          HasPartValue(bigint_values, DatePartSpecifier::MILLENNIUM);
        if (bigint_data) {
          bigint_data[idx] = PeriodOfYear<1000>(yyyy);
        }
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::QUARTER);
        if (bigint_data) {
          bigint_data[idx] = QuarterOperator::QuarterFromMonth(mm);
        }
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::ERA);
        if (bigint_data) {
          bigint_data[idx] = EraOperator::EraFromYear(yyyy);
        }
      }

      // Week calculations
      if (mask & DOW) {
        auto isodow = Date::ExtractISODayOfTheWeek(input);
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::DOW);
        if (bigint_data) {
          bigint_data[idx] = DayOfWeekOperator::DayOfWeekFromISO(isodow);
        }
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::ISODOW);
        if (bigint_data) {
          bigint_data[idx] = isodow;
        }
      }

      // ISO calculations
      if (mask & ISO) {
        int32_t ww = 0;
        int32_t iyyy = 0;
        Date::ExtractISOYearWeek(input, iyyy, ww);
        iyyy = Date::FromAstronomicalYear(iyyy);
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::WEEK);
        if (bigint_data) {
          bigint_data[idx] = ww;
        }
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::ISOYEAR);
        if (bigint_data) {
          bigint_data[idx] = iyyy;
        }
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::YEARWEEK);
        if (bigint_data) {
          bigint_data[idx] = YearWeekOperator::YearWeekFromParts(iyyy, ww);
        }
      }

      if (mask & EPOCH) {
        auto double_data =
          HasPartValue(double_values, DatePartSpecifier::EPOCH);
        if (double_data) {
          double_data[idx] = double(Date::Epoch(input));
        }
      }
      if (mask & DOY) {
        bigint_data = HasPartValue(bigint_values, DatePartSpecifier::DOY);
        if (bigint_data) {
          bigint_data[idx] = Date::ExtractDayOfTheYear(input);
        }
      }
      if (mask & JD) {
        auto double_data =
          HasPartValue(double_values, DatePartSpecifier::JULIAN_DAY);
        if (double_data) {
          double_data[idx] = double(Date::ExtractJulianDay(input));
        }
      }

      const part_mask_t time_mask = (mask & TIME) | (mask & ZONE);
      if (time_mask) {
        dtime_t zero(0);
        Operation(bigint_values, double_values, zero, idx, time_mask);
      }
    }

    template<typename TA>
    static inline void Operation(std::span<int64_t* const> bigint_values,
                                 std::span<double* const> double_values,
                                 const TA& input, const idx_t idx,
                                 const part_mask_t mask) {
      static_assert(TemporalCast::IS_TIME<TA>);
      int64_t* part_data;
      if (mask & TIME) {
        const auto micros = Extract<MicrosecondsOperator, int64_t>(input);
        part_data =
          HasPartValue(bigint_values, DatePartSpecifier::MICROSECONDS);
        if (part_data) {
          part_data[idx] = micros;
        }
        part_data =
          HasPartValue(bigint_values, DatePartSpecifier::MILLISECONDS);
        if (part_data) {
          part_data[idx] = micros / Interval::MICROS_PER_MSEC;
        }
        part_data = HasPartValue(bigint_values, DatePartSpecifier::SECOND);
        if (part_data) {
          part_data[idx] = micros / Interval::MICROS_PER_SEC;
        }
        part_data = HasPartValue(bigint_values, DatePartSpecifier::MINUTE);
        if (part_data) {
          part_data[idx] = Extract<MinutesOperator, int64_t>(input);
        }
        part_data = HasPartValue(bigint_values, DatePartSpecifier::HOUR);
        if (part_data) {
          part_data[idx] = Extract<HoursOperator, int64_t>(input);
        }
      }

      if (mask & EPOCH) {
        auto part_data = HasPartValue(double_values, DatePartSpecifier::EPOCH);
        if (part_data) {
          part_data[idx] = Extract<EpochOperator, double>(input);
        }
      }

      if (mask & ZONE) {
        part_data = HasPartValue(bigint_values, DatePartSpecifier::TIMEZONE);
        if (part_data) {
          part_data[idx] = Extract<TimezoneOperator, int64_t>(input);
        }
        part_data =
          HasPartValue(bigint_values, DatePartSpecifier::TIMEZONE_HOUR);
        if (part_data) {
          part_data[idx] = Extract<TimezoneHourOperator, int64_t>(input);
        }
        part_data =
          HasPartValue(bigint_values, DatePartSpecifier::TIMEZONE_MINUTE);
        if (part_data) {
          part_data[idx] = Extract<TimezoneMinuteOperator, int64_t>(input);
        }
      }
    }

    static inline void Operation(std::span<int64_t* const> bigint_values,
                                 std::span<double* const> double_values,
                                 const timestamp_t& input, const idx_t idx,
                                 const part_mask_t mask) {
      D_ASSERT(input.IsFinite());
      date_t d;
      dtime_t t;
      Timestamp::Convert(input, d, t);

      // Both define epoch and the Julian day, and the correct value is the sum.
      // So mask them out and compute them separately.
      Operation(bigint_values, double_values, d, idx,
                mask & (YMD | DOW | DOY | ISO));
      Operation(bigint_values, double_values, t, idx, mask & (TIME | ZONE));

      if (mask & EPOCH) {
        auto part_data = HasPartValue(double_values, DatePartSpecifier::EPOCH);
        if (part_data) {
          part_data[idx] = Extract<EpochOperator, double>(input);
        }
      }

      if (mask & JD) {
        auto part_data =
          HasPartValue(double_values, DatePartSpecifier::JULIAN_DAY);
        if (part_data) {
          part_data[idx] = Extract<JulianDayOperator, double>(input);
        }
      }
    }

    static inline void Operation(std::span<int64_t* const> bigint_values,
                                 std::span<double* const> double_values,
                                 const interval_t& input, const idx_t idx,
                                 const part_mask_t mask) {
      if (mask & YMD) {
        const auto mm = input.months % Interval::MONTHS_PER_YEAR;
        auto part_data = HasPartValue(bigint_values, DatePartSpecifier::YEAR);
        if (part_data) {
          part_data[idx] = input.months / Interval::MONTHS_PER_YEAR;
        }
        part_data = HasPartValue(bigint_values, DatePartSpecifier::MONTH);
        if (part_data) {
          part_data[idx] = mm;
        }
        part_data = HasPartValue(bigint_values, DatePartSpecifier::DAY);
        if (part_data) {
          part_data[idx] = input.days;
        }
        part_data = HasPartValue(bigint_values, DatePartSpecifier::DECADE);
        if (part_data) {
          part_data[idx] = input.months / Interval::MONTHS_PER_DECADE;
        }
        part_data = HasPartValue(bigint_values, DatePartSpecifier::CENTURY);
        if (part_data) {
          part_data[idx] = input.months / Interval::MONTHS_PER_CENTURY;
        }
        part_data = HasPartValue(bigint_values, DatePartSpecifier::MILLENNIUM);
        if (part_data) {
          part_data[idx] = input.months / Interval::MONTHS_PER_MILLENIUM;
        }
        part_data = HasPartValue(bigint_values, DatePartSpecifier::QUARTER);
        if (part_data) {
          part_data[idx] = mm / Interval::MONTHS_PER_QUARTER + 1;
        }
      }

      Operation(bigint_values, double_values, dtime_t(input.micros), idx,
                mask & TIME);

      if (mask & EPOCH) {
        auto part_data = HasPartValue(double_values, DatePartSpecifier::EPOCH);
        if (part_data) {
          part_data[idx] = Extract<EpochOperator, double>(input);
        }
      }
    }
  };
};

>>>>>>> origin/main
template<>
std::unique_ptr<BaseStatistics>
DatePart::EpochOperator::PropagateStatistics<dtime_t>(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto result = NumericStats::CreateEmpty(LogicalType::DOUBLE);
  result.CopyValidity(input.child_stats[0]);
  NumericStats::SetMin(result, Value::DOUBLE(0));
  NumericStats::SetMax(result, Value::DOUBLE(Interval::SECS_PER_DAY));
  return result.ToUnique();
}

template<>
std::unique_ptr<BaseStatistics>
DatePart::EpochOperator::PropagateStatistics<dtime_tz_t>(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto result = NumericStats::CreateEmpty(LogicalType::DOUBLE);
  result.CopyValidity(input.child_stats[0]);
  NumericStats::SetMin(result, Value::DOUBLE(-dtime_tz_t::MAX_OFFSET));
  NumericStats::SetMax(
    result, Value::DOUBLE(Interval::SECS_PER_DAY - dtime_tz_t::MIN_OFFSET));
  return result.ToUnique();
}

template<>
std::unique_ptr<BaseStatistics>
DatePart::TimezoneOperator::PropagateStatistics<dtime_tz_t>(
  ClientContext& context, FunctionStatisticsInput& input) {
  return PropagateSimpleDatePartStatistics<-16 * 60 * 60 + 1, 16 * 60 * 60 - 1,
                                           dtime_tz_t>(input.child_stats);
}

template<>
std::unique_ptr<BaseStatistics>
DatePart::TimezoneHourOperator::PropagateStatistics<dtime_tz_t>(
  ClientContext& context, FunctionStatisticsInput& input) {
  return PropagateSimpleDatePartStatistics<-15, 15, dtime_tz_t>(
    input.child_stats);
}

template<>
std::unique_ptr<BaseStatistics>
DatePart::TimezoneMinuteOperator::PropagateStatistics<dtime_tz_t>(
  ClientContext& context, FunctionStatisticsInput& input) {
  return PropagateSimpleDatePartStatistics<-59, 59, dtime_tz_t>(
    input.child_stats);
}

template<>
std::unique_ptr<BaseStatistics>
DatePart::PropagateZonedStatistics<DatePart::TimezoneOperator>(
  ClientContext& context, FunctionStatisticsInput& input) {
  return PropagateSimpleDatePartStatistics<
    -Interval::SECS_PER_DAY, Interval::SECS_PER_DAY, timestamp_tz_t>(
    input.child_stats);
}

template<>
std::unique_ptr<BaseStatistics>
DatePart::PropagateZonedStatistics<DatePart::TimezoneHourOperator>(
  ClientContext& context, FunctionStatisticsInput& input) {
  return PropagateSimpleDatePartStatistics<
    -Interval::HOURS_PER_DAY, Interval::HOURS_PER_DAY, timestamp_tz_t>(
    input.child_stats);
}

template<>
std::unique_ptr<BaseStatistics>
DatePart::PropagateZonedStatistics<DatePart::TimezoneMinuteOperator>(
  ClientContext& context, FunctionStatisticsInput& input) {
  return PropagateSimpleDatePartStatistics<
    -Interval::MINS_PER_HOUR, Interval::MINS_PER_HOUR, timestamp_tz_t>(
    input.child_stats);
}

<<<<<<< HEAD
template<typename T>
int64_t ExtractElement(DatePartSpecifier type, T element) {
  switch (type) {
    case DatePartSpecifier::YEAR:
      return DatePart::YearOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::MONTH:
      return DatePart::MonthOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::DAY:
      return DatePart::DayOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::DECADE:
      return DatePart::DecadeOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::CENTURY:
      return DatePart::CenturyOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::MILLENNIUM:
      return DatePart::MillenniumOperator::template Operation<T, int64_t>(
        element);
    case DatePartSpecifier::QUARTER:
      return DatePart::QuarterOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::DOW:
      return DatePart::DayOfWeekOperator::template Operation<T, int64_t>(
        element);
    case DatePartSpecifier::ISODOW:
      return DatePart::ISODayOfWeekOperator::template Operation<T, int64_t>(
        element);
    case DatePartSpecifier::DOY:
      return DatePart::DayOfYearOperator::template Operation<T, int64_t>(
        element);
    case DatePartSpecifier::WEEK:
      return DatePart::WeekOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::ISOYEAR:
      return DatePart::ISOYearOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::YEARWEEK:
      return DatePart::YearWeekOperator::template Operation<T, int64_t>(
        element);
    case DatePartSpecifier::MICROSECONDS:
      return DatePart::MicrosecondsOperator::template Operation<T, int64_t>(
        element);
    case DatePartSpecifier::MILLISECONDS:
      return DatePart::MillisecondsOperator::template Operation<T, int64_t>(
        element);
    case DatePartSpecifier::SECOND:
      return DatePart::SecondsOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::MINUTE:
      return DatePart::MinutesOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::HOUR:
      return DatePart::HoursOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::ERA:
      return DatePart::EraOperator::template Operation<T, int64_t>(element);
    case DatePartSpecifier::TIMEZONE:
      return DatePart::TimezoneOperator::template Operation<T, int64_t>(
        element);
    case DatePartSpecifier::TIMEZONE_HOUR:
      return DatePart::TimezoneHourOperator::template Operation<T, int64_t>(
        element);
    case DatePartSpecifier::TIMEZONE_MINUTE:
      return DatePart::TimezoneMinuteOperator::template Operation<T, int64_t>(
        element);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Specifier type not implemented for DATEPART"));
  }
}

template<typename T>
double ExtractDoubleElement(DatePartSpecifier type, T element) {
  switch (type) {
    case DatePartSpecifier::EPOCH:
      return DatePart::EpochOperator::template Operation<T, double>(element);
    case DatePartSpecifier::JULIAN_DAY:
      return DatePart::JulianDayOperator::template Operation<T, double>(
        element);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Specifier type not implemented for DATEPART"));
  }
=======
using DatePartOperators = irs::TypeAxis<
  irs::TypeEntry<DatePartSpecifier::YEAR, DatePart::YearOperator>,
  irs::TypeEntry<DatePartSpecifier::MONTH, DatePart::MonthOperator>,
  irs::TypeEntry<DatePartSpecifier::DAY, DatePart::DayOperator>,
  irs::TypeEntry<DatePartSpecifier::DECADE, DatePart::DecadeOperator>,
  irs::TypeEntry<DatePartSpecifier::CENTURY, DatePart::CenturyOperator>,
  irs::TypeEntry<DatePartSpecifier::MILLENNIUM, DatePart::MillenniumOperator>,
  irs::TypeEntry<DatePartSpecifier::QUARTER, DatePart::QuarterOperator>,
  irs::TypeEntry<DatePartSpecifier::DOW, DatePart::DayOfWeekOperator>,
  irs::TypeEntry<DatePartSpecifier::ISODOW, DatePart::ISODayOfWeekOperator>,
  irs::TypeEntry<DatePartSpecifier::DOY, DatePart::DayOfYearOperator>,
  irs::TypeEntry<DatePartSpecifier::WEEK, DatePart::WeekOperator>,
  irs::TypeEntry<DatePartSpecifier::ISOYEAR, DatePart::ISOYearOperator>,
  irs::TypeEntry<DatePartSpecifier::YEARWEEK, DatePart::YearWeekOperator>,
  irs::TypeEntry<DatePartSpecifier::MICROSECONDS,
                 DatePart::MicrosecondsOperator>,
  irs::TypeEntry<DatePartSpecifier::MILLISECONDS,
                 DatePart::MillisecondsOperator>,
  irs::TypeEntry<DatePartSpecifier::SECOND, DatePart::SecondsOperator>,
  irs::TypeEntry<DatePartSpecifier::MINUTE, DatePart::MinutesOperator>,
  irs::TypeEntry<DatePartSpecifier::HOUR, DatePart::HoursOperator>,
  irs::TypeEntry<DatePartSpecifier::ERA, DatePart::EraOperator>,
  irs::TypeEntry<DatePartSpecifier::TIMEZONE, DatePart::TimezoneOperator>,
  irs::TypeEntry<DatePartSpecifier::TIMEZONE_HOUR,
                 DatePart::TimezoneHourOperator>,
  irs::TypeEntry<DatePartSpecifier::TIMEZONE_MINUTE,
                 DatePart::TimezoneMinuteOperator>,
  irs::TypeEntry<DatePartSpecifier::EPOCH, DatePart::EpochOperator>,
  irs::TypeEntry<DatePartSpecifier::JULIAN_DAY, DatePart::JulianDayOperator>>;

template<DatePartSpecifier PART>
using DatePartResult =
  std::conditional_t<IsBigintDatepart(PART), int64_t, double>;

template<typename FUNC>
IRS_FORCE_INLINE inline auto ResolvePart(DatePartSpecifier part, FUNC&& func) {
  using Result =
    decltype(func.template
             operator()<DatePart::YearOperator, DatePartSpecifier::YEAR>());
  return irs::ResolveOr<DatePartOperators>(part, func, [] -> Result {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Specifier type not implemented for DATEPART"));
  });
>>>>>>> origin/main
}

template<typename T>
double ExtractPart(DatePartSpecifier part_code, T element) {
  return ResolvePart(part_code,
                     [&]<typename OP, DatePartSpecifier PART> IRS_FORCE_INLINE {
                       return static_cast<double>(
                         DatePart::Extract<OP, DatePartResult<PART>>(element));
                     });
}

template<typename T>
void DatePartFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  D_ASSERT(args.ColumnCount() == 2);
  const auto& spec_arg = args.data[0];
  const auto& date_arg = args.data[1];

  DatePartReader parts;
  BinaryExecutor::Execute<string_t, T, double>(
    spec_arg, date_arg, result,
    [&](string_t specifier, T date) -> std::optional<double> {
      if (!date.IsFinite()) {
        return std::nullopt;
      }
      return ExtractPart<T>(parts.Read(specifier), date);
    });
}

struct PartCallbacks {
  scalar_function_t function;
  function_statistics_t statistics;
};

template<typename OP, DatePartSpecifier PART>
PartCallbacks CallbacksOf(LogicalTypeId type) {
  using RESULT_TYPE = DatePartResult<PART>;
  const auto of = []<typename T> -> PartCallbacks {
    return {
      DatePart::UnaryFunction<T, RESULT_TYPE, OP>,
      OP::template PropagateStatistics<T>,
    };
  };
  if constexpr (IsTimePart(PART)) {
    switch (type) {
      case LogicalType::TIME:
        return of.template operator()<dtime_t>();
      case LogicalType::TIME_NS:
        return of.template operator()<dtime_ns_t>();
      case LogicalType::TIME_TZ:
        return of.template operator()<dtime_tz_t>();
      default:
        break;
    }
  }
  switch (type) {
    case LogicalType::TIMESTAMP:
    case LogicalType::TIMESTAMP_S:
    case LogicalType::TIMESTAMP_MS:
    case LogicalType::TIMESTAMP_NS:
      return of.template operator()<timestamp_t>();
    case LogicalType::TIMESTAMP_TZ:
      if constexpr (PART == DatePartSpecifier::EPOCH) {
        return of.template operator()<timestamp_t>();
      } else {
        return {
          DatePart::ZonedFunction<RESULT_TYPE, OP>,
          DatePart::PropagateZonedStatistics<OP>,
        };
      }
    case LogicalType::DATE:
      return of.template operator()<date_t>();
    case LogicalType::INTERVAL:
      // Interval part statistics are not supported.
      return {DatePart::UnaryFunction<interval_t, RESULT_TYPE, OP>, nullptr};
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported temporal type for DATE_PART"));
  }
}

PartCallbacks FindPartCallbacks(DatePartSpecifier part, LogicalTypeId type) {
  return ResolvePart(part, [type]<typename OP, DatePartSpecifier PART> {
    return CallbacksOf<OP, PART>(type);
  });
}

std::unique_ptr<FunctionData> DatePartBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto part_constant = input.TryGetConstant(0);
  if (!part_constant) {
    return nullptr;
  }

  // Replace constant parts with unary function equivalents.
  const auto part_name = part_constant->ToString();
  arguments.erase(arguments.begin());
  bound_function.GetArguments().erase(bound_function.GetArguments().begin());
  const auto type = (arguments[0]->GetReturnType().id());
  const auto part_code = GetDateTypePartSpecifier(part_name, type);
  bound_function.SetName(Identifier(DatePartUnaryFunctionName(part_code)));

  if (IsBigintDatepart(part_code)) {
    bound_function.SetReturnType(LogicalType::BIGINT);
  } else {
    bound_function.SetReturnType(LogicalType::DOUBLE);
  }
  auto callbacks = FindPartCallbacks(part_code, type);
  bound_function.SetFunctionCallback(std::move(callbacks.function));
  bound_function.SetStatisticsCallback(callbacks.statistics);

  return nullptr;
}

template<typename OP>
std::unique_ptr<FunctionData> BindIntervalPart(BindScalarFunctionInput& input) {
  if (input.GetArguments()[0]->GetReturnType().id() == LogicalTypeId::TIME) {
    DatePart::Extract<OP, int64_t>(dtime_t{});
  }
  return nullptr;
}

<<<<<<< HEAD
template<typename OP>
ScalarFunctionSet GetDatePartFunction() {
  ScalarFunctionSet operator_set;
  ScalarFunction date_fun({}, LogicalType::BIGINT,
                          DatePart::UnaryFunction<date_t, int64_t, OP>, nullptr,
                          OP::template PropagateStatistics<date_t>);
  date_fun.GetSignature().AddParameter("ts", LogicalType::DATE);
  operator_set.AddFunction(date_fun);
  ScalarFunction ts_fun({}, LogicalType::BIGINT,
                        DatePart::UnaryFunction<timestamp_t, int64_t, OP>,
                        nullptr, OP::template PropagateStatistics<timestamp_t>);
  ts_fun.GetSignature().AddParameter("ts", LogicalType::TIMESTAMP);
  operator_set.AddFunction(ts_fun);
  ScalarFunction interval_fun(
    {}, LogicalType::BIGINT,
    ScalarFunction::UnaryFunction<interval_t, int64_t, OP>,
    BindIntervalPart<OP>);
  interval_fun.GetSignature().AddParameter("ts", LogicalType::INTERVAL);
  interval_fun.SetFallible();
  operator_set.AddFunction(interval_fun);
  return operator_set;
}

ScalarFunctionSet GetGenericTimePartFunction(
  const LogicalType& result_type, scalar_function_t date_func,
  scalar_function_t ts_func, scalar_function_t interval_func,
  scalar_function_t time_func, scalar_function_t time_ns_func,
  scalar_function_t timetz_func, function_statistics_t date_stats,
  function_statistics_t ts_stats, function_statistics_t time_stats,
  function_statistics_t time_ns_stats, function_statistics_t timetz_stats,
  const Identifier& param_name = "ts") {
  ScalarFunctionSet operator_set;
  ScalarFunction date_fun({}, result_type, std::move(date_func), nullptr,
                          date_stats);
  date_fun.GetSignature().AddParameter(param_name, LogicalType::DATE);
  operator_set.AddFunction(date_fun);
  ScalarFunction ts_fun({}, result_type, std::move(ts_func), nullptr, ts_stats);
  ts_fun.GetSignature().AddParameter(param_name, LogicalType::TIMESTAMP);
  operator_set.AddFunction(ts_fun);
  ScalarFunction interval_fun({}, result_type, std::move(interval_func));
  interval_fun.GetSignature().AddParameter(param_name, LogicalType::INTERVAL);
  operator_set.AddFunction(interval_fun);
  ScalarFunction time_fun({}, result_type, std::move(time_func), nullptr,
                          time_stats);
  time_fun.GetSignature().AddParameter(param_name, LogicalType::TIME);
  operator_set.AddFunction(time_fun);
  ScalarFunction time_ns_fun({}, result_type, std::move(time_ns_func), nullptr,
                             time_ns_stats);
  time_ns_fun.GetSignature().AddParameter(param_name, LogicalType::TIME_NS);
  operator_set.AddFunction(time_ns_fun);
  ScalarFunction timetz_fun({}, result_type, std::move(timetz_func), nullptr,
                            timetz_stats);
  timetz_fun.GetSignature().AddParameter(param_name, LogicalType::TIME_TZ);
  operator_set.AddFunction(timetz_fun);
  return operator_set;
}

template<typename OP, typename TR = int64_t>
ScalarFunctionSet GetTimePartFunction(
=======
using DayTypes =
  irs::TypeAxis<LogicalTypeEntry<LogicalTypeId::DATE, date_t>,
                LogicalTypeEntry<LogicalTypeId::TIMESTAMP, timestamp_t>>;
using DatePartTypes =
  DayTypes::With<LogicalTypeEntry<LogicalTypeId::INTERVAL, interval_t>>;
using TimePartTypes =
  DatePartTypes::With<LogicalTypeEntry<LogicalTypeId::TIME, dtime_t>,
                      LogicalTypeEntry<LogicalTypeId::TIME_NS, dtime_ns_t>,
                      LogicalTypeEntry<LogicalTypeId::TIME_TZ, dtime_tz_t>>;
// TIMESTAMP WITH TIME ZONE has the same representation as TIMESTAMP so no
// need to defer to ICU
using InstantEntry = LogicalTypeEntry<LogicalTypeId::TIMESTAMP_TZ, timestamp_t>;
using NanosecondTypes = irs::TypeAxis<
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_NS, timestamp_ns_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_TZ_NS, timestamp_ns_t>>;

void AddPartFunction(ScalarFunctionSet& functions,
                     const LogicalType& result_type, std::string_view parameter,
                     LogicalTypeId type, scalar_function_t callback,
                     function_statistics_t statistics,
                     bind_scalar_function_t bind) {
  ScalarFunction function({}, result_type, std::move(callback), bind,
                          statistics);
  function.GetSignature().AddParameter(parameter, type);
  if (bind) {
    function.SetFallible();
  }
  functions.AddFunction(std::move(function));
}

template<typename TYPES, typename OP, typename TR = int64_t>
ScalarFunctionSet GetPartFunctions(
>>>>>>> origin/main
  const LogicalType& result_type = LogicalType::BIGINT,
  std::string_view parameter = "ts") {
  ScalarFunctionSet functions;
  TYPES::ForEach([&]<typename T, LogicalTypeId TYPE> {
    function_statistics_t statistics = nullptr;
    bind_scalar_function_t bind = nullptr;
    if constexpr (!std::is_same_v<T, interval_t>) {
      if constexpr (requires { &OP::template PropagateStatistics<T>; }) {
        statistics = OP::template PropagateStatistics<T>;
      }
    } else if constexpr (!TYPES::Contains(LogicalTypeId::TIME)) {
      bind = BindIntervalPart<OP>;
    }
    AddPartFunction(functions, result_type, parameter, TYPE,
                    DatePart::UnaryFunction<T, TR, OP>, statistics, bind);
  });
  return functions;
}

struct LastDayOperator {
  static date_t Of(date_t input) {
    int32_t yyyy, mm, dd;
    Date::Convert(input, yyyy, mm, dd);
    yyyy += (mm / 12);
    mm %= 12;
    ++mm;
    return Date::FromDate(yyyy, mm, 1) - 1;
  }
};

struct MonthNameOperator {
  static string_t Of(date_t input) {
    return Date::MONTH_NAMES[Date::ExtractMonth(input) - 1];
  }
};

struct DayNameOperator {
  static string_t Of(date_t input) {
    return Date::DAY_NAMES[DatePart::DayOfWeekOperator::DayOfWeekFromISO(
      Date::ExtractISODayOfTheWeek(input))];
  }
};

struct NoZoneOperator {
  template<typename TA, typename TR>
  static TR Operation(TA) {
    return 0;
  }
};

struct StructDatePart {
  using part_codes_t = std::vector<DatePartSpecifier>;

  struct BindData : public VariableReturnBindData {
    part_codes_t part_codes;

    explicit BindData(const LogicalType& stype, part_codes_t part_codes_p)
      : VariableReturnBindData(stype), part_codes(std::move(part_codes_p)) {}

    std::unique_ptr<FunctionData> Copy() const override {
      return std::make_unique<BindData>(stype, part_codes);
    }
  };

  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input) {
    auto part_codes = BindDatePartStruct(input);
    return std::make_unique<BindData>(input.GetBoundFunction().GetReturnType(),
                                      std::move(part_codes));
  }

  static scalar_function_t PartCallback(DatePartSpecifier part,
                                        LogicalTypeId type) {
    const bool is_zone = part == DatePartSpecifier::TIMEZONE ||
                         part == DatePartSpecifier::TIMEZONE_HOUR ||
                         part == DatePartSpecifier::TIMEZONE_MINUTE;
    if (is_zone && type == LogicalTypeId::DATE) {
      return DatePart::UnaryFunction<date_t, int64_t, NoZoneOperator>;
    }
    return DatePartUnaryCallback(part, type);
  }

  static void Function(DataChunk& args, ExpressionState& state,
                       Vector& result) {
    const auto& info = downCast<BindData>(
      *downCast<BoundFunctionExpression>(state.expr).BindInfo());
    const auto& input = args.data.back();
    const auto type = input.GetType().id();
    StructDateParts::Execute(input, result, [&](idx_t part, Vector& values) {
      PartCallback(info.part_codes[part], type)(args, state, values);
    });
  }

  static void SerializeFunction(Serializer& serializer,
                                const optional_ptr<FunctionData> bind_data_p,
                                const BoundScalarFunction& function) {
    D_ASSERT(bind_data_p);
    auto& info = downCast<BindData>(*bind_data_p);
    serializer.WriteProperty(100, "stype", info.stype);
    serializer.WriteProperty(101, "part_codes", info.part_codes);
  }

  static std::unique_ptr<FunctionData> DeserializeFunction(
    Deserializer& deserializer, BoundScalarFunction& bound_function) {
    auto stype = deserializer.ReadProperty<LogicalType>(100, "stype");
    auto part_codes = deserializer.ReadProperty<std::vector<DatePartSpecifier>>(
      101, "part_codes");
    return std::make_unique<BindData>(std::move(stype), std::move(part_codes));
  }

  static ScalarFunction GetFunction(LogicalTypeId type) {
    auto part_type = LogicalType::LIST(LogicalType::VARCHAR);
    auto result_type = LogicalType::STRUCT({});
    ScalarFunction result({}, result_type, Function, Bind);
    result.GetSignature()
      .AddParameter("part_list", part_type)
      .AddParameter("ts", LogicalType(type));
    result.SetSerializeCallback(SerializeFunction);
    result.SetDeserializeCallback(DeserializeFunction);
    return result;
  }
};
<<<<<<< HEAD
=======

>>>>>>> origin/main
void SetNonDecreasingExceptInterval(ScalarFunctionSet& functions) {
  functions.ApplyToFunctions([](ScalarFunction& function) {
    // Interval components need not preserve the normalized interval ordering.
    if (function.GetSignature().GetParameter(0).GetType() !=
        LogicalType::INTERVAL) {
      function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
    }
  });
}

}  // namespace

void StructDateParts::Execute(
  const Vector& input, Vector& result,
  absl::FunctionRef<void(idx_t part, Vector& values)> execute_part) {
  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    ConstantVector::SetNull(result, ConstantVector::IsNull(input));
  } else {
    result.SetVectorType(VectorType::FLAT_VECTOR);
    FlatVector::ValidityMutable(result).Combine(input, input.size());
  }
  auto& parts = StructVector::GetEntries(result);
  for (idx_t part = 0; part < parts.size(); part++) {
    execute_part(part, parts[part]);
  }
  result.Verify();
}

scalar_function_t ZonedDatePart::Function(DatePartSpecifier part) {
  return FindPartCallbacks(part, LogicalTypeId::TIMESTAMP_TZ).function;
}

scalar_function_t ZonedDatePart::LastDayFunction() {
  return DatePart::ZonedFunction<date_t, LastDayOperator>;
}

scalar_function_t ZonedDatePart::MonthNameFunction() {
  return DatePart::ZonedFunction<string_t, MonthNameOperator>;
}

scalar_function_t ZonedDatePart::DayNameFunction() {
  return DatePart::ZonedFunction<string_t, DayNameOperator>;
}

function_statistics_t ZonedDatePart::Statistics(DatePartSpecifier part) {
  return FindPartCallbacks(part, LogicalTypeId::TIMESTAMP_TZ).statistics;
}

double ZonedDatePart::Extract(DatePartSpecifier part, timestamp_tz_t instant,
                              const TimestampTzZone* zone) {
  return ExtractPart(part, ZonedTimestamp(instant, zone));
}

std::vector<DatePartSpecifier> BindDatePartStruct(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  // collect names and deconflict, construct return type
  auto parts_list = input.GetConstant(0);

  irs::containers::FlatHashSet<std::string> names;
  child_list_t<LogicalType> struct_children;
  std::vector<DatePartSpecifier> part_codes;
  if (parts_list.type().id() == LogicalTypeId::LIST) {
    auto& list_children = ListValue::GetChildren(parts_list);
    if (list_children.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(SQLQuotedIdentifier::ToString(bound_function.GetName()),
                " requires non-empty lists of part names"));
    }
    for (const auto& part_value : list_children) {
      if (part_value.IsNull()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
          ERR_MSG("NULL struct entry name in ",
                  SQLQuotedIdentifier::ToString(bound_function.GetName())));
      }
      const auto part_name = part_value.ToString();
      const auto part_code =
        GetDateTypePartSpecifier(part_name, arguments[1]->GetReturnType());
      if (!names.insert(part_name).second) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
          ERR_MSG("Duplicate struct entry name \"", part_name, "\" in ",
                  SQLQuotedIdentifier::ToString(bound_function.GetName())));
      }
      part_codes.emplace_back(part_code);
      const auto part_type =
        IsBigintDatepart(part_code) ? LogicalType::BIGINT : LogicalType::DOUBLE;
      struct_children.emplace_back(part_name, part_type);
    }
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
      ERR_MSG(SQLQuotedIdentifier::ToString(bound_function.GetName()),
              " can only take constant lists of part names"));
  }

  bound_function.SetReturnType(LogicalType::STRUCT(struct_children));
  return part_codes;
}

ScalarFunctionSet YearFun::GetFunctions() {
<<<<<<< HEAD
  auto set = GetDatePartFunction<DatePart::YearOperator>();
=======
  auto set = GetPartFunctions<DatePartTypes, DatePart::YearOperator>();
>>>>>>> origin/main
  SetNonDecreasingExceptInterval(set);
  return set;
}

ScalarFunctionSet MonthFun::GetFunctions() {
<<<<<<< HEAD
  return GetDatePartFunction<DatePart::MonthOperator>();
}

ScalarFunctionSet DayFun::GetFunctions() {
  return GetDatePartFunction<DatePart::DayOperator>();
=======
  return GetPartFunctions<DatePartTypes, DatePart::MonthOperator>();
}

ScalarFunctionSet DayFun::GetFunctions() {
  return GetPartFunctions<DatePartTypes, DatePart::DayOperator>();
>>>>>>> origin/main
}

ScalarFunctionSet DecadeFun::GetFunctions() {
  auto set = GetPartFunctions<DatePartTypes, DatePart::DecadeOperator>();
  SetNonDecreasingExceptInterval(set);
  return set;
}

ScalarFunctionSet CenturyFun::GetFunctions() {
  auto set = GetPartFunctions<DatePartTypes, DatePart::CenturyOperator>();
  SetNonDecreasingExceptInterval(set);
  return set;
}

ScalarFunctionSet MillenniumFun::GetFunctions() {
  auto set = GetPartFunctions<DatePartTypes, DatePart::MillenniumOperator>();
  SetNonDecreasingExceptInterval(set);
  return set;
}

ScalarFunctionSet QuarterFun::GetFunctions() {
  return GetPartFunctions<DatePartTypes, DatePart::QuarterOperator>();
}

ScalarFunctionSet DayOfWeekFun::GetFunctions() {
  return GetPartFunctions<DatePartTypes, DatePart::DayOfWeekOperator>();
}

ScalarFunctionSet ISODayOfWeekFun::GetFunctions() {
  return GetPartFunctions<DatePartTypes, DatePart::ISODayOfWeekOperator>();
}

ScalarFunctionSet DayOfYearFun::GetFunctions() {
  return GetPartFunctions<DatePartTypes, DatePart::DayOfYearOperator>();
}

ScalarFunctionSet WeekFun::GetFunctions() {
  return GetPartFunctions<DatePartTypes, DatePart::WeekOperator>();
}

ScalarFunctionSet ISOYearFun::GetFunctions() {
  auto set = GetPartFunctions<DatePartTypes, DatePart::ISOYearOperator>();
  set.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return set;
}

ScalarFunctionSet EraFun::GetFunctions() {
  auto set = GetPartFunctions<DatePartTypes, DatePart::EraOperator>();
  set.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return set;
}

ScalarFunctionSet TimezoneFun::GetFunctions() {
  auto operator_set =
    GetPartFunctions<TimePartTypes, DatePart::TimezoneOperator>();

  // PG also defines timezone(INTERVAL, TIME_TZ) => TIME_TZ
  ScalarFunction function(
    {}, LogicalType::TIME_TZ,
    DatePart::TimezoneOperator::BinaryFunction<interval_t, dtime_tz_t,
                                               dtime_tz_t>);
  function.GetSignature()
    .AddParameter("offset", LogicalType::INTERVAL)
    .AddParameter("time_tz", LogicalType::TIME_TZ);

  operator_set.AddFunction(function);

  operator_set.SetFallible();

  return operator_set;
}

static ScalarFunctionSet WithFallibleDatesAndIntervals(ScalarFunctionSet set) {
  set.ApplyToFunctions([](ScalarFunction& function) {
    const auto type = function.GetSignature().GetParameter(0).GetType().id();
    if (type == LogicalTypeId::DATE || type == LogicalTypeId::INTERVAL) {
      function.SetFallible();
    }
  });
  return set;
}

ScalarFunctionSet TimezoneHourFun::GetFunctions() {
  return WithFallibleDatesAndIntervals(
    GetPartFunctions<TimePartTypes, DatePart::TimezoneHourOperator>());
}

ScalarFunctionSet TimezoneMinuteFun::GetFunctions() {
  return WithFallibleDatesAndIntervals(
    GetPartFunctions<TimePartTypes, DatePart::TimezoneMinuteOperator>());
}

ScalarFunctionSet EpochFun::GetFunctions() {
  auto set = GetPartFunctions<TimePartTypes, DatePart::EpochOperator, double>(
    LogicalType::DOUBLE, "temporal");
  SetNonDecreasingExceptInterval(set);
  return set;
}

ScalarFunctionSet EpochNsFun::GetFunctions() {
  using TYPES = NanosecondTypes::Join<TimePartTypes::With<InstantEntry>>;
  auto operator_set =
    GetPartFunctions<TYPES, DatePart::EpochNanosecondsOperator>(
      LogicalType::BIGINT, "temporal");
  operator_set.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  // these overflow at the representable extremes, so the failure must be
  // reportable
  operator_set.SetFallible();
  return operator_set;
}

ScalarFunctionSet EpochUsFun::GetFunctions() {
  auto operator_set = GetPartFunctions<TimePartTypes::With<InstantEntry>,
                                       DatePart::EpochMicrosecondsOperator>(
    LogicalType::BIGINT, "temporal");
  operator_set.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  // these overflow at the representable extremes, so the failure must be
  // reportable
  operator_set.SetFallible();
  return operator_set;
}

ScalarFunctionSet EpochMsFun::GetFunctions() {
  auto operator_set = GetPartFunctions<TimePartTypes::With<InstantEntry>,
                                       DatePart::EpochMillisOperator>(
    LogicalType::BIGINT, "temporal");
  SetNonDecreasingExceptInterval(operator_set);
  // these overflow at the representable extremes, so the failure must be
  // reportable
  operator_set.SetFallible();
  return operator_set;
}

ScalarFunctionSet MakeTimestampMsFun::GetFunctions() {
  ScalarFunctionSet operator_set("make_timestamp_ms");
  ScalarFunction inverse_fun({}, LogicalType::TIMESTAMP,
                             DatePart::EpochMillisOperator::Inverse);
  inverse_fun.GetSignature().AddParameter("nanos", LogicalType::BIGINT);
  operator_set.AddFunction(inverse_fun);
  operator_set.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  // these overflow at the representable extremes, so the failure must be
  // reportable
  operator_set.SetFallible();
  return operator_set;
}

ScalarFunctionSet NanosecondsFun::GetFunctions() {
  using TYPES = NanosecondTypes::Join<TimePartTypes>::With<InstantEntry>;
  return GetPartFunctions<TYPES, DatePart::NanosecondsOperator>(
    LogicalType::BIGINT, "tsns");
}

ScalarFunctionSet MicrosecondsFun::GetFunctions() {
  return GetPartFunctions<TimePartTypes, DatePart::MicrosecondsOperator>();
}

ScalarFunctionSet MillisecondsFun::GetFunctions() {
  return GetPartFunctions<TimePartTypes, DatePart::MillisecondsOperator>();
}

ScalarFunctionSet SecondsFun::GetFunctions() {
  return GetPartFunctions<TimePartTypes, DatePart::SecondsOperator>();
}

ScalarFunctionSet MinutesFun::GetFunctions() {
  return GetPartFunctions<TimePartTypes, DatePart::MinutesOperator>();
}

ScalarFunctionSet HoursFun::GetFunctions() {
  return GetPartFunctions<TimePartTypes, DatePart::HoursOperator>();
}

ScalarFunctionSet YearWeekFun::GetFunctions() {
  auto set = GetPartFunctions<DatePartTypes, DatePart::YearWeekOperator>();
  set.SetUnaryArgProperties(ArgProperties().NonDecreasingAboveZero());
  return set;
}

ScalarFunctionSet DayOfMonthFun::GetFunctions() {
  return GetPartFunctions<DatePartTypes, DatePart::DayOperator>();
}

ScalarFunctionSet WeekDayFun::GetFunctions() {
  return GetPartFunctions<DatePartTypes, DatePart::DayOfWeekOperator>();
}

ScalarFunctionSet WeekOfYearFun::GetFunctions() {
  return GetPartFunctions<DatePartTypes, DatePart::WeekOperator>();
}

ScalarFunctionSet LastDayFun::GetFunctions() {
  auto last_day =
    GetPartFunctions<DayTypes, LastDayOperator, date_t>(LogicalType::DATE);
  last_day.SetFallible();
  last_day.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  last_day.ApplyToFunctions([](ScalarFunction& function) {
    function.SetBucketRewriteCallback(LastDayBucketRewrite);
  });
  return last_day;
}

ScalarFunctionSet MonthNameFun::GetFunctions() {
  auto monthname = GetPartFunctions<DayTypes, MonthNameOperator, string_t>(
    LogicalType::VARCHAR);
  monthname.ApplyToFunctions([](ScalarFunction& function) {
    function.SetBucketRewriteCallback(MonthNameBucketRewrite);
  });
  return monthname;
}

ScalarFunctionSet DayNameFun::GetFunctions() {
  auto dayname =
    GetPartFunctions<DayTypes, DayNameOperator, string_t>(LogicalType::VARCHAR);
  dayname.ApplyToFunctions([](ScalarFunction& function) {
    function.SetBucketRewriteCallback(DayNameBucketRewrite);
  });
  return dayname;
}

ScalarFunctionSet JulianDayFun::GetFunctions() {
  return GetPartFunctions<DayTypes, DatePart::JulianDayOperator, double>(
    LogicalType::DOUBLE);
}

//! Binding date_part with a constant part replaces it with the unary part
//! function (year, month, ...), so the bound call has one argument and must be
//! rendered under the replacement's own name
static std::unique_ptr<ParsedExpression> DatePartUnbind(
  FunctionUnbindInput& input) {
  auto& function = input.expression.Function();
  if (input.children.size() != 1 && input.children.size() != 2) {
    return nullptr;
  }
  return FunctionExpression::Builtin(input.children.size() == 1
                                       ? function.GetName()
                                       : function.GetDefinition()->name,
                                     std::move(input.children));
}

ScalarFunctionSet DatePartFun::GetFunctions() {
  using TYPES =
    DayTypes::With<LogicalTypeEntry<LogicalTypeId::TIME, dtime_t>,
                   LogicalTypeEntry<LogicalTypeId::TIME_NS, dtime_ns_t>,
                   LogicalTypeEntry<LogicalTypeId::INTERVAL, interval_t>,
                   LogicalTypeEntry<LogicalTypeId::TIME_TZ, dtime_tz_t>>;

  ScalarFunctionSet date_part;
  TYPES::ForEach([&]<typename T, LogicalTypeId TYPE> {
    ScalarFunction function({}, LogicalType::DOUBLE, DatePartFunction<T>,
                            DatePartBind);
    function.GetSignature()
      .AddParameter("part", LogicalType::VARCHAR)
      .AddParameter("ts", TYPE);
    function.SetUnbindCallback(DatePartUnbind);
    date_part.AddFunction(std::move(function));
  });

  // struct variants
<<<<<<< HEAD
  for (const auto type : {LogicalTypeId::DATE, LogicalTypeId::TIMESTAMP,
                          LogicalTypeId::TIME, LogicalTypeId::TIME_NS,
                          LogicalTypeId::INTERVAL, LogicalTypeId::TIME_TZ}) {
    date_part.AddFunction(StructDatePart::GetFunction(type));
  }
=======
  TYPES::ForEach([&]<typename T, LogicalTypeId TYPE> {
    date_part.AddFunction(StructDatePart::GetFunction<T>(TYPE));
  });
>>>>>>> origin/main

  date_part.SetFallible();

  return date_part;
}

}  // namespace duckdb
