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

#include <limits>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/executor/variadic.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/timestamptz/bucket.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/time_bucket_fast.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct ICUTimeBucket : public ICUDateFunc {
  using Kind = ICUTimeBucketFast::Kind;

  static Kind Classify(const interval_t& width) {
    const auto kind = ICUTimeBucketFast::Classify(width);
    if (kind != Kind::NONE) {
      return kind;
    }
    if ((width.months != 0) + (width.days != 0) + (width.micros != 0) > 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(width.months == 0
                  ? "Day intervals cannot have time component"
                  : "Month intervals cannot have day or time component"));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("the bucket width of time_bucket() must be greater "
                            "than 0"));
  }

  static inline timestamp_tz_t WidthConvertibleToDaysCommon(
    int32_t bucket_width_days, const timestamp_tz_t ts,
    const timestamp_tz_t origin, TZCalendar& calendar) {
    int64_t ts_days =
      Subtract(calendar.GetCalendar(), DatePartSpecifier::DAY, origin, ts);
    int64_t result_days = (ts_days / bucket_width_days) * bucket_width_days;
    if (result_days < std::numeric_limits<int32_t>::min() ||
        result_days > std::numeric_limits<int32_t>::max()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Timestamp out of range"));
    }
    auto bucket = Add(calendar, origin,
                      interval_t{0, static_cast<int32_t>(result_days), 0});
    while (ts < bucket) {
      bucket = Add(calendar, bucket, interval_t{0, -bucket_width_days, 0});
    }

    return bucket;
  }

  static inline timestamp_tz_t WidthConvertibleToMonthsCommon(
    int32_t bucket_width_months, const timestamp_tz_t ts,
    const timestamp_tz_t origin, TZCalendar& calendar_p) {
    const auto trunc_months = TruncationFactory(DatePartSpecifier::MONTH);

    auto calendar = calendar_p.GetCalendar();
    uint64_t tmp_micros = SetTime(calendar, ts);
    trunc_months(calendar, tmp_micros);
    auto truncated_ts = GetTimeUnsafe(calendar, tmp_micros);

    tmp_micros = SetTime(calendar, origin);
    trunc_months(calendar, tmp_micros);
    auto truncated_origin = GetTimeUnsafe(calendar, tmp_micros);

    int32_t ts_months = NumericCast<int64_t, int32_t>(
      SubtractTruncated(calendar, DatePartSpecifier::MONTH, truncated_origin,
                        truncated_ts));  // NOLINT
    auto result_months =
      (ts_months / bucket_width_months) * bucket_width_months;
    if (result_months < std::numeric_limits<int32_t>::min() ||
        result_months > std::numeric_limits<int32_t>::max()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Timestamp out of range"));
    }
    if (ts_months < 0 && ts_months % bucket_width_months != 0) {
      result_months =
        SubtractOperatorOverflowCheck::Operation<int32_t, int32_t, int32_t>(
          result_months, bucket_width_months);
    }

    return Add(calendar_p, truncated_origin,
               interval_t{static_cast<int32_t>(result_months), 0, 0});
  }

  static timestamp_tz_t Start(Kind kind, const interval_t& width,
                              timestamp_tz_t ts, timestamp_tz_t origin,
                              TZCalendar& calendar) {
    if (!ts.IsFinite()) {
      return ts;
    }
    switch (kind) {
      case Kind::MICROS:
        return timestamp_tz_t(DateTrunc::BucketStart(
          ts.value, width.micros,
          DateTrunc::FloorMod(origin.value, width.micros)));
      case Kind::DAYS:
        return WidthConvertibleToDaysCommon(width.days, ts, origin, calendar);
      default:
        return WidthConvertibleToMonthsCommon(width.months, ts, origin,
                                              calendar);
    }
  }

  static timestamp_tz_t DefaultOrigin(Kind kind, TZCalendar& calendar) {
    return ICUDateFunc::FromNaive(
      calendar.GetCalendar(),
      timestamp_t(kind == Kind::MONTHS
                    ? ICUTimeBucketFast::DEFAULT_ORIGIN_MICROS_2
                    : DateTrunc::BUCKET_ORIGIN_MICROS));
  }

  static CalendarCacheState& CacheOf(ExpressionState& state) {
    return downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));
  }

  static void ICUTimeBucketTimeZoneFunction(DataChunk& args,
                                            ExpressionState& state,
                                            Vector& result) {
    D_ASSERT(args.ColumnCount() == 3);
    if (ICUTimeBucketFast::TryTimeZone(args, result)) {
      return;
    }
    auto& cache = CacheOf(state);
    interval_t constant_width;
    string_t constant_tz;
    if (ICUConstantArgs::TryGet(args.data[0], constant_width) &&
        ICUConstantArgs::TryGet(args.data[2], constant_tz)) {
      auto& calendar = cache.GetTZCalendar(constant_tz);
      const auto kind = ICUTimeBucketFast::Classify(constant_width);
      const auto origin = DefaultOrigin(kind, calendar);
      UnaryExecutor::Execute<timestamp_tz_t, timestamp_tz_t>(
        args.data[1], result, args.size(), [&](timestamp_tz_t ts) {
          return Start(kind != Kind::NONE ? kind : Classify(constant_width),
                       constant_width, ts, origin, calendar);
        });
      return;
    }
    TernaryExecutor::Execute<interval_t, timestamp_tz_t, string_t,
                             timestamp_tz_t>(
      args.data[0], args.data[1], args.data[2], result,
      [&](interval_t width, timestamp_tz_t ts, string_t tz) {
        auto& calendar = cache.GetTZCalendar(tz);
        const auto kind = Classify(width);
        return Start(kind, width, ts, DefaultOrigin(kind, calendar), calendar);
      });
  }

  static void ICUTimeBucketTimeZoneOriginFunction(DataChunk& args,
                                                  ExpressionState& state,
                                                  Vector& result) {
    D_ASSERT(args.ColumnCount() == 4);

    if (ICUTimeBucketFast::TryTimeZoneOrigin(args, result)) {
      return;
    }
    auto& cache = CacheOf(state);
    VariadicExecutor::Execute<timestamp_tz_t, interval_t, timestamp_tz_t,
                              string_t, timestamp_tz_t>(
      args, result,
      [&](interval_t width, timestamp_tz_t ts, string_t tz,
          timestamp_tz_t origin) -> std::optional<timestamp_tz_t> {
        auto& calendar = cache.GetTZCalendar(tz);
        if (!origin.IsFinite()) {
          return std::nullopt;
        }
        return Start(Classify(width), width, ts, origin, calendar);
      });
  }

  static void AddTimeBucketFunction(BuiltinFunctions& loader) {
    ScalarFunctionSet set("time_bucket");
    ScalarFunction timezone_fun({}, LogicalType::TIMESTAMP_TZ,
                                ICUTimeBucketTimeZoneFunction, Bind);
    timezone_fun.GetSignature()
      .AddParameter("bucket_width", LogicalType::INTERVAL)
      .AddParameter("timestamp", LogicalType::TIMESTAMP_TZ)
      .AddParameter("timezone", LogicalType::VARCHAR);
    set.AddFunction(timezone_fun);
    ScalarFunction timezone_origin_fun(
      {}, LogicalType::TIMESTAMP_TZ, ICUTimeBucketTimeZoneOriginFunction, Bind);
    timezone_origin_fun.GetSignature()
      .AddParameter("bucket_width", LogicalType::INTERVAL)
      .AddParameter("timestamp", LogicalType::TIMESTAMP_TZ)
      .AddParameter("timezone", LogicalType::VARCHAR)
      .AddParameter("origin", LogicalType::TIMESTAMP_TZ);
    set.AddFunction(timezone_origin_fun);
    set.ApplyToFunctions([](ScalarFunction& func) {
      func.SetFallible();
      func.SetInitStateCallback(InitCalendarCache);
      func.SetArgProperties(1, ArgProperties().NonDecreasing());
      func.SetBucketRewriteCallback(ICUTimeBucketBucketRewrite);
    });
    loader.AddFunction(set);
  }
};

void RegisterICUTimeBucketFunctions(BuiltinFunctions& loader) {
  ICUTimeBucket::AddTimeBucketFunction(loader);
}

}  // namespace duckdb
