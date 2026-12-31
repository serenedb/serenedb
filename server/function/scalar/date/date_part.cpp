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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/types/date_part_specifier.hpp"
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
#include "iresearch/vector/struct.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/date/date_bucket_rewrite.hpp"
#include "server/function/scalar/date/date_lookup_cache.hpp"
#include "server/function/scalar/date/date_part_reader.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/zoned_date_functions.hpp"
#include "server/function/scalar/timestamptz/zoned_timestamp.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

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

template<typename OP>
struct DateCacheLocalState : public FunctionLocalState {
  explicit DateCacheLocalState() {}

  DateLookupCache<OP> cache;
};

template<typename OP>
std::unique_ptr<FunctionLocalState> InitDateCacheLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  return std::make_unique<DateCacheLocalState<OP>>();
}

struct DatePart {
  static dtime_t AsTime(dtime_ns_t input) {
    return dtime_t(input.value / Interval::NANOS_PER_MICRO);
  }

  template<typename OP, typename TR, typename TA>
  IRS_FORCE_INLINE static TR Extract(TA input) {
    if constexpr (requires { OP::Of(input); }) {
      return OP::Of(input);
    } else if constexpr (std::is_same_v<TA, timestamp_t>) {
      D_ASSERT(input.IsFinite());
      return OP::Of(Timestamp::GetDate(input));
    } else if constexpr (std::is_same_v<TA, ZonedTimestamp>) {
      if constexpr (requires { OP::Of(input.time); }) {
        return OP::Of(input.time);
      } else {
        return OP::Of(input.date);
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
    template<typename TA, typename TR, typename DATA_TYPE>
    static inline TR Operation(TA input, ValidityMask& mask, idx_t idx,
                               DATA_TYPE& data) {
      if (input.IsFinite()) {
        return Extract<OP, TR>(input);
      } else {
        mask.SetInvalid(idx);
        return TR();
      }
    }
  };

  template<typename TA, typename TR, typename OP>
  static void UnaryFunction(DataChunk& input, ExpressionState& state,
                            Vector& result) {
    D_ASSERT(input.ColumnCount() >= 1);
    if constexpr (TemporalCast::IS_TIME<TA> || std::is_same_v<TA, interval_t>) {
      UnaryExecutor::Execute<TA, TR>(
        input.data.back(), result,
        [](TA value) { return Extract<OP, TR>(value); });
    } else {
      using IOP = PartOperator<OP>;
      std::nullptr_t no_data = nullptr;
      UnaryExecutor::GenericExecute<TA, TR, IOP>(input.data.back(), result,
                                                 no_data, true);
    }
  }

  template<typename TR, typename OP>
  static void ZonedFunction(DataChunk& input, ExpressionState& state,
                            Vector& result) {
    const auto& info = downCast<ICUDateFunc::BindData>(
      *downCast<BoundFunctionExpression>(state.expr).BindInfo());
    UnaryExecutor::Execute<timestamp_tz_t, TR>(
      input.data.back(), result,
      [zone = info.zone.get()](timestamp_tz_t instant) -> std::optional<TR> {
        if (!instant.IsFinite()) {
          return std::nullopt;
        }
        return Extract<OP, TR>(ZonedTimestamp(instant, zone));
      });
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
  template<int32_t YEARS>
  static inline int64_t PeriodOfYear(int32_t year) {
    if (year > 0) [[likely]] {
      return (static_cast<uint32_t>(year) + YEARS - 1) / YEARS;
    }
    return -((YEARS - year) / YEARS);
  }

  struct YearOperator {
    static constexpr std::string_view kUnits = "year";

    static int64_t Of(date_t input) {
      return PeriodOfYear<1>(Date::ExtractYear(input));
    }
    static int64_t Of(interval_t input) {
      return input.months / Interval::MONTHS_PER_YEAR;
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, YearOperator>(input.child_stats);
    }
  };

  struct MonthOperator {
    static constexpr std::string_view kUnits = "month";

    static int64_t Of(date_t input) { return Date::ExtractMonth(input); }
    static int64_t Of(interval_t input) {
      return input.months % Interval::MONTHS_PER_YEAR;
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
    static int64_t Of(date_t input) {
      return YearOperator::Of(input) * 12 + MonthOperator::Of(input);
    }
  };

  struct DayOperator {
    static constexpr std::string_view kUnits = "day";

    static int64_t Of(date_t input) { return Date::ExtractDay(input); }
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

  struct DecadeOperator {
    static constexpr std::string_view kUnits = "decade";

    // From the PG docs: "The year field divided by 10"
    static inline int64_t DecadeOfYear(int32_t year) {
      if (year >= 0) [[likely]] {
        return static_cast<uint32_t>(year) / 10;
      }
      return -((9 - year) / 10);
    }

    static int64_t Of(date_t input) {
      return DecadeOfYear(Date::ExtractYear(input));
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

  struct CenturyOperator {
    static constexpr std::string_view kUnits = "century";

    // From the PG docs:
    // "The first century starts at 0001-01-01 00:00:00 AD, although they did
    // not know it at the time. This definition applies to all Gregorian
    // calendar countries. There is no century number 0, you go from -1 century
    // to 1 century. If you disagree with this, please write your complaint to:
    // Pope, Cathedral Saint-Peter of Roma, Vatican." (To be fair, His Holiness
    // had nothing to do with this - it was the lack of zero in the counting
    // systems of the time...)
    static int64_t Of(date_t input) {
      return PeriodOfYear<100>(Date::ExtractYear(input));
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

  struct MillenniumOperator {
    static constexpr std::string_view kUnits = "millennium";

    // See the century comment
    static int64_t Of(date_t input) {
      return PeriodOfYear<1000>(Date::ExtractYear(input));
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

  struct QuarterOperator {
    static constexpr std::string_view kUnits = "quarter";

    template<typename TR>
    static TR QuarterFromMonth(TR mm) {
      return (mm - 1) / Interval::MONTHS_PER_QUARTER + 1;
    }

    static int64_t Of(date_t input) {
      return QuarterFromMonth(Date::ExtractMonth(input));
    }
    static int64_t Of(interval_t input) {
      return MonthOperator::Of(input) / Interval::MONTHS_PER_QUARTER + 1;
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

  struct DayOfWeekOperator {
    static constexpr std::string_view kUnits = "dow";

    template<typename TR>
    static TR DayOfWeekFromISO(TR isodow) {
      // day of the week (Sunday = 0, Saturday = 6)
      // turn sunday into 0 by doing mod 7
      return isodow % 7;
    }

    static int64_t Of(date_t input) {
      return DayOfWeekFromISO(Date::ExtractISODayOfTheWeek(input));
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateSimpleDatePartStatistics<0, 6, T>(input.child_stats);
    }
  };

  struct ISODayOfWeekOperator {
    static constexpr std::string_view kUnits = "isodow";

    static int64_t Of(date_t input) {
      // isodow (Monday = 1, Sunday = 7)
      return Date::ExtractISODayOfTheWeek(input);
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateSimpleDatePartStatistics<1, 7, T>(input.child_stats);
    }
  };

  struct DayOfYearOperator {
    static constexpr std::string_view kUnits = "doy";

    static int64_t Of(date_t input) { return Date::ExtractDayOfTheYear(input); }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<1, 366, T, DayOfYearOperator,
                                                 YearOperator>(
        input.child_stats);
    }
  };

  struct WeekOperator {
    static constexpr std::string_view kUnits = "week";

    static int64_t Of(date_t input) {
      return Date::ExtractISOWeekNumber(input);
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<1, 53, T, WeekOperator,
                                                 ISOYearOperator>(
        input.child_stats);
    }
  };

  struct ISOYearOperator {
    static constexpr std::string_view kUnits = "isoyear";

    static int64_t Of(date_t input) {
      return Date::FromAstronomicalYear(Date::ExtractISOYearNumber(input));
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, ISOYearOperator>(input.child_stats);
    }
  };

  struct YearWeekOperator {
    static constexpr std::string_view kUnits = "yearweek";

    template<typename TR>
    static TR YearWeekFromParts(TR yyyy, TR ww) {
      return yyyy * 100 + ((yyyy > 0) ? ww : -ww);
    }

    static int64_t Of(date_t input) {
      int32_t yyyy, ww;
      Date::ExtractISOYearWeek(input, yyyy, ww);
      return YearWeekFromParts(Date::FromAstronomicalYear(yyyy), ww);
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

  struct MicrosecondsOperator {
    // remove everything but the second & microsecond part
    static int64_t Of(date_t) { return 0; }
    static int64_t Of(timestamp_t input) {
      D_ASSERT(input.IsFinite());
      return DateTrunc::FloorMod(input.value, Interval::MICROS_PER_MINUTE);
    }
    static int64_t Of(interval_t input) {
      return input.micros % Interval::MICROS_PER_MINUTE;
    }
    static int64_t Of(dtime_t input) {
      return input.value % Interval::MICROS_PER_MINUTE;
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<
        0, 59999999, T, MicrosecondsOperator, DayHourMinuteParentOperator>(
        input.child_stats);
    }
  };

  struct MillisecondsOperator {
    template<typename TA>
    static int64_t Of(TA input) {
      return Extract<MicrosecondsOperator, int64_t>(input) /
             Interval::MICROS_PER_MSEC;
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<
        0, 59999, T, MillisecondsOperator, DayHourMinuteParentOperator>(
        input.child_stats);
    }
  };

  struct SecondsOperator {
    template<typename TA>
    static int64_t Of(TA input) {
      return Extract<MicrosecondsOperator, int64_t>(input) /
             Interval::MICROS_PER_SEC;
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<0, 59, T, SecondsOperator,
                                                 DayHourMinuteParentOperator>(
        input.child_stats);
    }
  };

  struct MinutesOperator {
    // remove the hour part, and truncate to minutes
    static int64_t Of(date_t) { return 0; }
    static int64_t Of(timestamp_t input) {
      D_ASSERT(input.IsFinite());
      return DateTrunc::FloorMod(input.value, Interval::MICROS_PER_HOUR) /
             Interval::MICROS_PER_MINUTE;
    }
    static int64_t Of(interval_t input) {
      return (input.micros % Interval::MICROS_PER_HOUR) /
             Interval::MICROS_PER_MINUTE;
    }
    static int64_t Of(dtime_t input) {
      return (input.value % Interval::MICROS_PER_HOUR) /
             Interval::MICROS_PER_MINUTE;
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagatePartWithinParentStatistics<0, 59, T, MinutesOperator,
                                                 DayHourParentOperator>(
        input.child_stats);
    }
  };

  struct HoursOperator {
    static int64_t Of(date_t) { return 0; }
    static int64_t Of(timestamp_t input) {
      D_ASSERT(input.IsFinite());
      return DateTrunc::FloorMod(input.value, Interval::MICROS_PER_DAY) /
             Interval::MICROS_PER_HOUR;
    }
    static int64_t Of(interval_t input) {
      return input.micros / Interval::MICROS_PER_HOUR;
    }
    static int64_t Of(dtime_t input) {
      return input.value / Interval::MICROS_PER_HOUR;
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
    }

    template<typename T>
    static std::unique_ptr<BaseStatistics> PropagateStatistics(
      ClientContext& context, FunctionStatisticsInput& input) {
      return PropagateDatePartStatistics<T, EpochOperator, double>(
        input.child_stats, LogicalType::DOUBLE);
    }
  };

  struct EraOperator {
    static constexpr std::string_view kUnits = "era";

    template<typename TR>
    static TR EraFromYear(TR yyyy) {
      return yyyy > 0 ? 1 : 0;
    }

    static int64_t Of(date_t input) {
      return EraFromYear(Date::ExtractYear(input));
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

    template<typename TA>
    static inline void Operation(std::span<int64_t* const> bigint_values,
                                 std::span<double* const> double_values,
                                 const TA& input, const idx_t idx,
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
  };
};

template<typename OP, typename T>
void DatePartCachedFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  auto& lstate = downCast<DateCacheLocalState<OP>>(
    *ExecuteFunctionState::GetFunctionState(state));
  UnaryExecutor::Execute<T, int64_t>(args.data[0], result, [&](T input) {
    return lstate.cache.ExtractElement(input);
  });
}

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

template<>
void DatePart::StructOperator::Operation(
  std::span<int64_t* const> bigint_values,
  std::span<double* const> double_values, const dtime_t& input, const idx_t idx,
  const part_mask_t mask) {
  int64_t* part_data;
  if (mask & TIME) {
    const auto micros = Extract<MicrosecondsOperator, int64_t>(input);
    part_data = HasPartValue(bigint_values, DatePartSpecifier::MICROSECONDS);
    if (part_data) {
      part_data[idx] = micros;
    }
    part_data = HasPartValue(bigint_values, DatePartSpecifier::MILLISECONDS);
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
      part_data[idx] = 0;
    }
    part_data = HasPartValue(bigint_values, DatePartSpecifier::TIMEZONE_HOUR);
    if (part_data) {
      part_data[idx] = 0;
    }
    part_data = HasPartValue(bigint_values, DatePartSpecifier::TIMEZONE_MINUTE);
    if (part_data) {
      part_data[idx] = 0;
    }
  }
}

template<>
void DatePart::StructOperator::Operation(
  std::span<int64_t* const> bigint_values,
  std::span<double* const> double_values, const dtime_ns_t& input,
  const idx_t idx, const part_mask_t mask) {
  int64_t* part_data;
  if (mask & TIME) {
    const auto micros = Extract<MicrosecondsOperator, int64_t>(input);
    part_data = HasPartValue(bigint_values, DatePartSpecifier::MICROSECONDS);
    if (part_data) {
      part_data[idx] = micros;
    }
    part_data = HasPartValue(bigint_values, DatePartSpecifier::MILLISECONDS);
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
      part_data[idx] = 0;
    }
    part_data = HasPartValue(bigint_values, DatePartSpecifier::TIMEZONE_HOUR);
    if (part_data) {
      part_data[idx] = 0;
    }
    part_data = HasPartValue(bigint_values, DatePartSpecifier::TIMEZONE_MINUTE);
    if (part_data) {
      part_data[idx] = 0;
    }
  }
}

template<>
void DatePart::StructOperator::Operation(
  std::span<int64_t* const> bigint_values,
  std::span<double* const> double_values, const dtime_tz_t& input,
  const idx_t idx, const part_mask_t mask) {
  int64_t* part_data;
  if (mask & TIME) {
    const auto micros = Extract<MicrosecondsOperator, int64_t>(input);
    part_data = HasPartValue(bigint_values, DatePartSpecifier::MICROSECONDS);
    if (part_data) {
      part_data[idx] = micros;
    }
    part_data = HasPartValue(bigint_values, DatePartSpecifier::MILLISECONDS);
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
    part_data = HasPartValue(bigint_values, DatePartSpecifier::TIMEZONE_HOUR);
    if (part_data) {
      part_data[idx] = Extract<TimezoneHourOperator, int64_t>(input);
    }
    part_data = HasPartValue(bigint_values, DatePartSpecifier::TIMEZONE_MINUTE);
    if (part_data) {
      part_data[idx] = Extract<TimezoneMinuteOperator, int64_t>(input);
    }
    return;
  }
}

template<>
void DatePart::StructOperator::Operation(
  std::span<int64_t* const> bigint_values,
  std::span<double* const> double_values, const timestamp_t& input,
  const idx_t idx, const part_mask_t mask) {
  D_ASSERT(input.IsFinite());
  date_t d;
  dtime_t t;
  Timestamp::Convert(input, d, t);

  // Both define epoch, and the correct value is the sum.
  // So mask it out and compute it separately.
  Operation(bigint_values, double_values, d, idx,
            mask & ~UnsafeNumericCast<part_mask_t>(EPOCH));
  Operation(bigint_values, double_values, t, idx,
            mask & ~UnsafeNumericCast<part_mask_t>(EPOCH));

  if (mask & EPOCH) {
    auto part_data = HasPartValue(double_values, DatePartSpecifier::EPOCH);
    if (part_data) {
      part_data[idx] = Extract<EpochOperator, double>(input);
    }
  }

  if (mask & JD) {
    auto part_data = HasPartValue(double_values, DatePartSpecifier::JULIAN_DAY);
    if (part_data) {
      part_data[idx] = Extract<JulianDayOperator, double>(input);
    }
  }
}

template<>
void DatePart::StructOperator::Operation(
  std::span<int64_t* const> bigint_values,
  std::span<double* const> double_values, const interval_t& input,
  const idx_t idx, const part_mask_t mask) {
  int64_t* part_data;
  if (mask & YMD) {
    const auto mm = input.months % Interval::MONTHS_PER_YEAR;
    part_data = HasPartValue(bigint_values, DatePartSpecifier::YEAR);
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

  if (mask & TIME) {
    const auto micros = Extract<MicrosecondsOperator, int64_t>(input);
    part_data = HasPartValue(bigint_values, DatePartSpecifier::MICROSECONDS);
    if (part_data) {
      part_data[idx] = micros;
    }
    part_data = HasPartValue(bigint_values, DatePartSpecifier::MILLISECONDS);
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
}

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
  using Result = decltype(func.template operator()<DatePart::YearOperator,
                                                   DatePartSpecifier::YEAR>());
  return irs::ResolveOr<DatePartOperators>(part, func, [] -> Result {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Specifier type not implemented for DATEPART"));
  });
}

template<typename T>
double ExtractPart(DatePartSpecifier part_code, T element) {
  return ResolvePart(
    part_code, [&]<typename OP, DatePartSpecifier PART> IRS_FORCE_INLINE {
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

template<typename OP, init_local_state_t DATE_CACHE = nullptr>
ScalarFunctionSet GetGenericDatePartFunction(scalar_function_t date_func,
                                             scalar_function_t ts_func) {
  ScalarFunctionSet operator_set;
  ScalarFunction date_fun({}, LogicalType::BIGINT, std::move(date_func),
                          nullptr, OP::template PropagateStatistics<date_t>,
                          DATE_CACHE);
  date_fun.GetSignature().AddParameter("ts", LogicalType::DATE);
  operator_set.AddFunction(date_fun);
  ScalarFunction ts_fun({}, LogicalType::BIGINT, std::move(ts_func), nullptr,
                        OP::template PropagateStatistics<timestamp_t>,
                        DATE_CACHE);
  ts_fun.GetSignature().AddParameter("ts", LogicalType::TIMESTAMP);
  operator_set.AddFunction(ts_fun);
  ScalarFunction interval_fun(
    {}, LogicalType::BIGINT,
    DatePart::UnaryFunction<interval_t, int64_t, OP>, BindIntervalPart<OP>);
  interval_fun.GetSignature().AddParameter("ts", LogicalType::INTERVAL);
  interval_fun.SetFallible();
  operator_set.AddFunction(interval_fun);
  return operator_set;
}

template<typename OP>
ScalarFunctionSet GetDatePartFunction() {
  return GetGenericDatePartFunction<OP>(
    DatePart::UnaryFunction<date_t, int64_t, OP>,
    DatePart::UnaryFunction<timestamp_t, int64_t, OP>);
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
  const LogicalType& result_type = LogicalType::BIGINT,
  const Identifier& param_name = "ts") {
  return GetGenericTimePartFunction(
    result_type, DatePart::UnaryFunction<date_t, TR, OP>,
    DatePart::UnaryFunction<timestamp_t, TR, OP>,
    DatePart::UnaryFunction<interval_t, TR, OP>,
    DatePart::UnaryFunction<dtime_t, TR, OP>,
    DatePart::UnaryFunction<dtime_ns_t, TR, OP>,
    DatePart::UnaryFunction<dtime_tz_t, TR, OP>,
    OP::template PropagateStatistics<date_t>,
    OP::template PropagateStatistics<timestamp_t>,
    OP::template PropagateStatistics<dtime_t>,
    OP::template PropagateStatistics<dtime_ns_t>,
    OP::template PropagateStatistics<dtime_tz_t>, param_name);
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
    return Date::MONTH_NAMES[DatePart::MonthOperator::Of(input) - 1];
  }
};

struct DayNameOperator {
  static string_t Of(date_t input) {
    return Date::DAY_NAMES[DatePart::DayOfWeekOperator::Of(input)];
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

  template<typename INPUT_TYPE>
  static void Function(DataChunk& args, ExpressionState& state,
                       Vector& result) {
    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<BindData>(*func_expr.BindInfo());
    // the part list is folded into the bind data during the bind - only the
    // trailing temporal argument is read. plans written by versions that erased
    // the part list have a single argument
    D_ASSERT(args.ColumnCount() == 1 || args.ColumnCount() == 2);
    const auto count = args.size();
    const Vector& input = args.data[args.ColumnCount() - 1];

    // Type counts
    constexpr auto kBigintCount = size_t(DatePartSpecifier::BEGIN_DOUBLE) -
                                  size_t(DatePartSpecifier::BEGIN_BIGINT);
    constexpr auto kDoubleCount = size_t(DatePartSpecifier::BEGIN_INVALID) -
                                  size_t(DatePartSpecifier::BEGIN_DOUBLE);
    std::array<int64_t*, kBigintCount> bigint_values{};
    std::array<double*, kDoubleCount> double_values{};
    const auto part_mask = DatePart::StructOperator::GetMask(info.part_codes);

    auto& child_entries = StructVector::GetEntries(result);

    // The first computer of a part "owns" it
    // and other requesters just reference the owner
    std::array<size_t, size_t(DatePartSpecifier::JULIAN_DAY) + 1> owners;
    owners.fill(child_entries.size());
    for (size_t col = 0; col < child_entries.size(); ++col) {
      const auto part_index = size_t(info.part_codes[col]);
      if (owners[part_index] == child_entries.size()) {
        owners[part_index] = col;
      }
    }

    auto entries = input.Values<INPUT_TYPE>();

    // Start with a valid flat vector
    result.SetVectorType(VectorType::FLAT_VECTOR);
    auto& res_valid = FlatVector::ValidityMutable(result);
    if (res_valid.GetData()) {
      res_valid.SetAllValid(count);
    }

    // Start with valid children
    for (size_t col = 0; col < child_entries.size(); ++col) {
      auto& child_entry = child_entries[col];
      child_entry.SetVectorType(VectorType::FLAT_VECTOR);
      auto& child_validity = FlatVector::ValidityMutable(child_entry);
      if (child_validity.GetData()) {
        child_validity.SetAllValid(count);
      }

      // Pre-multiplex
      const auto part_index = size_t(info.part_codes[col]);
      if (owners[part_index] == col) {
        if (IsBigintDatepart(info.part_codes[col])) {
          bigint_values[part_index - size_t(DatePartSpecifier::BEGIN_BIGINT)] =
            FlatVector::GetDataMutable<int64_t>(child_entry);
        } else {
          double_values[part_index - size_t(DatePartSpecifier::BEGIN_DOUBLE)] =
            FlatVector::GetDataMutable<double>(child_entry);
        }
      }
    }

    for (idx_t i = 0; i < count; ++i) {
      auto entry = entries[i];
      if (entry.IsValid()) {
        if (Value::IsFinite(entry.GetValue())) {
          DatePart::StructOperator::Operation(bigint_values, double_values,
                                              entry.GetValue(), i, part_mask);
        } else {
          for (auto& child_entry : child_entries) {
            FlatVector::ValidityMutable(child_entry).SetInvalid(i);
          }
        }
      } else {
        res_valid.SetInvalid(i);
        for (auto& child_entry : child_entries) {
          FlatVector::ValidityMutable(child_entry).SetInvalid(i);
        }
      }
    }

    // Reference any duplicate parts
    for (size_t col = 0; col < child_entries.size(); ++col) {
      const auto part_index = size_t(info.part_codes[col]);
      const auto owner = owners[part_index];
      if (owner != col) {
        child_entries[col].Reference(child_entries[owner]);
      }
    }

    result.Verify();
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

  template<typename INPUT_TYPE>
  static ScalarFunction GetFunction(const LogicalType& temporal_type) {
    auto part_type = LogicalType::LIST(LogicalType::VARCHAR);
    auto result_type = LogicalType::STRUCT({});
    ScalarFunction result({}, result_type, Function<INPUT_TYPE>, Bind);
    result.GetSignature()
      .AddParameter("part_list", part_type)
      .AddParameter("ts", temporal_type);
    result.SetSerializeCallback(SerializeFunction);
    result.SetDeserializeCallback(DeserializeFunction);
    return result;
  }
};
template<typename OP>
ScalarFunctionSet GetCachedDatepartFunction() {
  return GetGenericDatePartFunction<OP, InitDateCacheLocalState<OP>>(
    DatePartCachedFunction<OP, date_t>,
    DatePartCachedFunction<OP, timestamp_t>);
}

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
  auto set = GetCachedDatepartFunction<DatePart::YearOperator>();
  SetNonDecreasingExceptInterval(set);
  return set;
}

ScalarFunctionSet MonthFun::GetFunctions() {
  return GetCachedDatepartFunction<DatePart::MonthOperator>();
}

ScalarFunctionSet DayFun::GetFunctions() {
  return GetCachedDatepartFunction<DatePart::DayOperator>();
}

ScalarFunctionSet DecadeFun::GetFunctions() {
  auto set = GetDatePartFunction<DatePart::DecadeOperator>();
  SetNonDecreasingExceptInterval(set);
  return set;
}

ScalarFunctionSet CenturyFun::GetFunctions() {
  auto set = GetDatePartFunction<DatePart::CenturyOperator>();
  SetNonDecreasingExceptInterval(set);
  return set;
}

ScalarFunctionSet MillenniumFun::GetFunctions() {
  auto set = GetDatePartFunction<DatePart::MillenniumOperator>();
  SetNonDecreasingExceptInterval(set);
  return set;
}

ScalarFunctionSet QuarterFun::GetFunctions() {
  return GetDatePartFunction<DatePart::QuarterOperator>();
}

ScalarFunctionSet DayOfWeekFun::GetFunctions() {
  return GetDatePartFunction<DatePart::DayOfWeekOperator>();
}

ScalarFunctionSet ISODayOfWeekFun::GetFunctions() {
  return GetDatePartFunction<DatePart::ISODayOfWeekOperator>();
}

ScalarFunctionSet DayOfYearFun::GetFunctions() {
  return GetDatePartFunction<DatePart::DayOfYearOperator>();
}

ScalarFunctionSet WeekFun::GetFunctions() {
  return GetDatePartFunction<DatePart::WeekOperator>();
}

ScalarFunctionSet ISOYearFun::GetFunctions() {
  auto set = GetDatePartFunction<DatePart::ISOYearOperator>();
  set.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return set;
}

ScalarFunctionSet EraFun::GetFunctions() {
  auto set = GetDatePartFunction<DatePart::EraOperator>();
  set.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return set;
}

ScalarFunctionSet TimezoneFun::GetFunctions() {
  auto operator_set = GetTimePartFunction<DatePart::TimezoneOperator>();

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
    GetTimePartFunction<DatePart::TimezoneHourOperator>());
}

ScalarFunctionSet TimezoneMinuteFun::GetFunctions() {
  return WithFallibleDatesAndIntervals(
    GetTimePartFunction<DatePart::TimezoneMinuteOperator>());
}

ScalarFunctionSet EpochFun::GetFunctions() {
  auto set = GetTimePartFunction<DatePart::EpochOperator, double>(
    LogicalType::DOUBLE, "temporal");
  SetNonDecreasingExceptInterval(set);
  return set;
}

ScalarFunctionSet EpochNsFun::GetFunctions() {
  using OP = DatePart::EpochNanosecondsOperator;
  auto operator_set = GetTimePartFunction<OP>(LogicalType::BIGINT, "temporal");

  // TIMESTAMP WITH TIME ZONE has the same representation as TIMESTAMP so no
  // need to defer to ICU
  auto tstz_func = DatePart::UnaryFunction<timestamp_t, int64_t, OP>;
  auto tstz_stats = OP::template PropagateStatistics<timestamp_t>;
  ScalarFunction tstz_fun({}, LogicalType::BIGINT, tstz_func, nullptr,
                          tstz_stats);
  tstz_fun.GetSignature().AddParameter("temporal", LogicalType::TIMESTAMP_TZ);
  operator_set.AddFunction(tstz_fun);
  auto tsns_func = DatePart::UnaryFunction<timestamp_ns_t, int64_t, OP>;
  ScalarFunction tsns_fun({}, LogicalType::BIGINT, tsns_func);
  tsns_fun.GetSignature().AddParameter("temporal", LogicalType::TIMESTAMP_NS);
  operator_set.AddFunction(tsns_fun);
  ScalarFunction tstz_ns_fun({}, LogicalType::BIGINT, tsns_func);
  tstz_ns_fun.GetSignature().AddParameter("temporal",
                                          LogicalType::TIMESTAMP_TZ_NS);
  operator_set.AddFunction(tstz_ns_fun);
  operator_set.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  // these overflow at the representable extremes, so the failure must be
  // reportable
  operator_set.SetFallible();
  return operator_set;
}

ScalarFunctionSet EpochUsFun::GetFunctions() {
  using OP = DatePart::EpochMicrosecondsOperator;
  auto operator_set = GetTimePartFunction<OP>(LogicalType::BIGINT, "temporal");

  // TIMESTAMP WITH TIME ZONE has the same representation as TIMESTAMP so no
  // need to defer to ICU
  auto tstz_func = DatePart::UnaryFunction<timestamp_t, int64_t, OP>;
  auto tstz_stats = OP::template PropagateStatistics<timestamp_t>;
  ScalarFunction tstz_fun({}, LogicalType::BIGINT, tstz_func, nullptr,
                          tstz_stats);
  tstz_fun.GetSignature().AddParameter("temporal", LogicalType::TIMESTAMP_TZ);
  operator_set.AddFunction(tstz_fun);
  operator_set.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  // these overflow at the representable extremes, so the failure must be
  // reportable
  operator_set.SetFallible();
  return operator_set;
}

ScalarFunctionSet EpochMsFun::GetFunctions() {
  using OP = DatePart::EpochMillisOperator;
  auto operator_set = GetTimePartFunction<OP>(LogicalType::BIGINT, "temporal");

  // TIMESTAMP WITH TIME ZONE has the same representation as TIMESTAMP so no
  // need to defer to ICU
  auto tstz_func = DatePart::UnaryFunction<timestamp_t, int64_t, OP>;
  auto tstz_stats = OP::template PropagateStatistics<timestamp_t>;
  ScalarFunction tstz_fun({}, LogicalType::BIGINT, tstz_func, nullptr,
                          tstz_stats);
  tstz_fun.GetSignature().AddParameter("temporal", LogicalType::TIMESTAMP_TZ);
  operator_set.AddFunction(tstz_fun);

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
  using OP = DatePart::NanosecondsOperator;
  using TR = int64_t;
  const LogicalType& result_type = LogicalType::BIGINT;
  auto operator_set = GetTimePartFunction<OP, TR>(result_type, "tsns");

  auto ns_func = DatePart::UnaryFunction<timestamp_ns_t, TR, OP>;
  auto ns_stats = OP::template PropagateStatistics<timestamp_ns_t>;
  ScalarFunction ns_fun({}, result_type, ns_func, nullptr, ns_stats);
  ns_fun.GetSignature().AddParameter("tsns", LogicalType::TIMESTAMP_NS);
  operator_set.AddFunction(ns_fun);
  ScalarFunction tz_ns_fun({}, result_type, ns_func, nullptr, ns_stats);
  tz_ns_fun.GetSignature().AddParameter("tsns", LogicalType::TIMESTAMP_TZ_NS);
  operator_set.AddFunction(tz_ns_fun);

  // TIMESTAMP WITH TIME ZONE has the same representation as TIMESTAMP so no
  // need to defer to ICU
  auto tstz_func = DatePart::UnaryFunction<timestamp_t, TR, OP>;
  auto tstz_stats = OP::template PropagateStatistics<timestamp_t>;
  ScalarFunction tstz_fun({}, result_type, tstz_func, nullptr, tstz_stats);
  tstz_fun.GetSignature().AddParameter("tsns", LogicalType::TIMESTAMP_TZ);
  operator_set.AddFunction(tstz_fun);

  return operator_set;
}

ScalarFunctionSet MicrosecondsFun::GetFunctions() {
  return GetTimePartFunction<DatePart::MicrosecondsOperator>();
}

ScalarFunctionSet MillisecondsFun::GetFunctions() {
  return GetTimePartFunction<DatePart::MillisecondsOperator>();
}

ScalarFunctionSet SecondsFun::GetFunctions() {
  return GetTimePartFunction<DatePart::SecondsOperator>();
}

ScalarFunctionSet MinutesFun::GetFunctions() {
  return GetTimePartFunction<DatePart::MinutesOperator>();
}

ScalarFunctionSet HoursFun::GetFunctions() {
  return GetTimePartFunction<DatePart::HoursOperator>();
}

ScalarFunctionSet YearWeekFun::GetFunctions() {
  auto set = GetDatePartFunction<DatePart::YearWeekOperator>();
  set.SetUnaryArgProperties(ArgProperties().NonDecreasingAboveZero());
  return set;
}

ScalarFunctionSet DayOfMonthFun::GetFunctions() {
  return GetDatePartFunction<DatePart::DayOperator>();
}

ScalarFunctionSet WeekDayFun::GetFunctions() {
  return GetDatePartFunction<DatePart::DayOfWeekOperator>();
}

ScalarFunctionSet WeekOfYearFun::GetFunctions() {
  return GetDatePartFunction<DatePart::WeekOperator>();
}

ScalarFunctionSet LastDayFun::GetFunctions() {
  ScalarFunctionSet last_day;
  ScalarFunction date_fun(
    {}, LogicalType::DATE,
    DatePart::UnaryFunction<date_t, date_t, LastDayOperator>);
  date_fun.GetSignature().AddParameter("ts", LogicalType::DATE);
  last_day.AddFunction(date_fun);
  ScalarFunction ts_fun(
    {}, LogicalType::DATE,
    DatePart::UnaryFunction<timestamp_t, date_t, LastDayOperator>);
  ts_fun.GetSignature().AddParameter("ts", LogicalType::TIMESTAMP);
  last_day.AddFunction(ts_fun);
  last_day.SetFallible();
  last_day.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  last_day.ApplyToFunctions([](ScalarFunction& function) {
    function.SetBucketRewriteCallback(LastDayBucketRewrite);
  });
  return last_day;
}

ScalarFunctionSet MonthNameFun::GetFunctions() {
  ScalarFunctionSet monthname;
  ScalarFunction date_fun(
    {}, LogicalType::VARCHAR,
    DatePart::UnaryFunction<date_t, string_t, MonthNameOperator>);
  date_fun.GetSignature().AddParameter("ts", LogicalType::DATE);
  monthname.AddFunction(date_fun);
  ScalarFunction ts_fun(
    {}, LogicalType::VARCHAR,
    DatePart::UnaryFunction<timestamp_t, string_t, MonthNameOperator>);
  ts_fun.GetSignature().AddParameter("ts", LogicalType::TIMESTAMP);
  monthname.AddFunction(ts_fun);
  monthname.ApplyToFunctions([](ScalarFunction& function) {
    function.SetBucketRewriteCallback(MonthNameBucketRewrite);
  });
  return monthname;
}

ScalarFunctionSet DayNameFun::GetFunctions() {
  ScalarFunctionSet dayname;
  ScalarFunction date_fun(
    {}, LogicalType::VARCHAR,
    DatePart::UnaryFunction<date_t, string_t, DayNameOperator>);
  date_fun.GetSignature().AddParameter("ts", LogicalType::DATE);
  dayname.AddFunction(date_fun);
  ScalarFunction ts_fun(
    {}, LogicalType::VARCHAR,
    DatePart::UnaryFunction<timestamp_t, string_t, DayNameOperator>);
  ts_fun.GetSignature().AddParameter("ts", LogicalType::TIMESTAMP);
  dayname.AddFunction(ts_fun);
  dayname.ApplyToFunctions([](ScalarFunction& function) {
    function.SetBucketRewriteCallback(DayNameBucketRewrite);
  });
  return dayname;
}

ScalarFunctionSet JulianDayFun::GetFunctions() {
  using OP = DatePart::JulianDayOperator;

  ScalarFunctionSet operator_set;
  auto date_func = DatePart::UnaryFunction<date_t, double, OP>;
  auto date_stats = OP::template PropagateStatistics<date_t>;
  ScalarFunction date_fun({}, LogicalType::DOUBLE, date_func, nullptr,
                          date_stats);
  date_fun.GetSignature().AddParameter("ts", LogicalType::DATE);
  operator_set.AddFunction(date_fun);
  auto ts_func = DatePart::UnaryFunction<timestamp_t, double, OP>;
  auto ts_stats = OP::template PropagateStatistics<timestamp_t>;
  ScalarFunction ts_fun({}, LogicalType::DOUBLE, ts_func, nullptr, ts_stats);
  ts_fun.GetSignature().AddParameter("ts", LogicalType::TIMESTAMP);
  operator_set.AddFunction(ts_fun);

  return operator_set;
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

// Names the "part,ts" pair shared by date_part's per-type overloads.
static ScalarFunction NamePartTsArguments(ScalarFunction fun,
                                          const LogicalType& type) {
  fun.GetSignature()
    .AddParameter("part", LogicalType::VARCHAR)
    .AddParameter("ts", type);
  fun.SetUnbindCallback(DatePartUnbind);
  return fun;
}

ScalarFunctionSet DatePartFun::GetFunctions() {
  ScalarFunctionSet date_part;
  date_part.AddFunction(
    NamePartTsArguments(ScalarFunction({}, LogicalType::DOUBLE,
                                       DatePartFunction<date_t>, DatePartBind),
                        LogicalType::DATE));
  date_part.AddFunction(NamePartTsArguments(
    ScalarFunction({}, LogicalType::DOUBLE, DatePartFunction<timestamp_t>,
                   DatePartBind),
    LogicalType::TIMESTAMP));
  date_part.AddFunction(
    NamePartTsArguments(ScalarFunction({}, LogicalType::DOUBLE,
                                       DatePartFunction<dtime_t>, DatePartBind),
                        LogicalType::TIME));
  date_part.AddFunction(NamePartTsArguments(
    ScalarFunction({}, LogicalType::DOUBLE, DatePartFunction<dtime_ns_t>,
                   DatePartBind),
    LogicalType::TIME_NS));
  date_part.AddFunction(NamePartTsArguments(
    ScalarFunction({}, LogicalType::DOUBLE, DatePartFunction<interval_t>,
                   DatePartBind),
    LogicalType::INTERVAL));
  date_part.AddFunction(NamePartTsArguments(
    ScalarFunction({}, LogicalType::DOUBLE, DatePartFunction<dtime_tz_t>,
                   DatePartBind),
    LogicalType::TIME_TZ));

  // struct variants
  date_part.AddFunction(StructDatePart::GetFunction<date_t>(LogicalType::DATE));
  date_part.AddFunction(
    StructDatePart::GetFunction<timestamp_t>(LogicalType::TIMESTAMP));
  date_part.AddFunction(
    StructDatePart::GetFunction<dtime_t>(LogicalType::TIME));
  date_part.AddFunction(
    StructDatePart::GetFunction<dtime_ns_t>(LogicalType::TIME_NS));
  date_part.AddFunction(
    StructDatePart::GetFunction<interval_t>(LogicalType::INTERVAL));
  date_part.AddFunction(
    StructDatePart::GetFunction<dtime_tz_t>(LogicalType::TIME_TZ));

  date_part.SetFallible();

  return date_part;
}

}  // namespace duckdb
