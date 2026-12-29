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
#include "server/function/scalar/date/interval_shift.hpp"
#include "server/function/scalar/timestamptz/bucket.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/time_bucket_fast.hpp"
#include "server/function/scalar/timestamptz/zoned_date_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct ICUTimeBucket : public ICUDateFunc {
  // Use 2000-01-03 00:00:00 (Monday) as origin when bucket_width is days,
  // hours, ... for TimescaleDB compatibility There are 10959 days between
  // 1970-01-01 and 2000-01-03
  constexpr static const int64_t DEFAULT_ORIGIN_MICROS_1 =
    10959 * Interval::MICROS_PER_DAY;
  // Use 2000-01-01 as origin when bucket_width is months, years, ... for
  // TimescaleDB compatibility There are 10957 days between 1970-01-01 and
  // 2000-01-01
  constexpr static const int64_t DEFAULT_ORIGIN_MICROS_2 =
    10957 * Interval::MICROS_PER_DAY;

  enum struct BucketWidthType {
    CONVERTIBLE_TO_MICROS,
    CONVERTIBLE_TO_DAYS,
    CONVERTIBLE_TO_MONTHS,
    UNCLASSIFIED,
  };

  static inline BucketWidthType ClassifyBucketWidth(
    const interval_t bucket_width) {
    if (bucket_width.months == 0 && bucket_width.days == 0 &&
        bucket_width.micros > 0) {
      return BucketWidthType::CONVERTIBLE_TO_MICROS;
    } else if (bucket_width.months == 0 && bucket_width.days >= 0 &&
               bucket_width.micros == 0) {
      return BucketWidthType::CONVERTIBLE_TO_DAYS;
    } else if (bucket_width.months > 0 && bucket_width.days == 0 &&
               bucket_width.micros == 0) {
      return BucketWidthType::CONVERTIBLE_TO_MONTHS;
    } else {
      return BucketWidthType::UNCLASSIFIED;
    }
  }

  static inline BucketWidthType ClassifyBucketWidthErrorThrow(
    const interval_t bucket_width) {
    if (bucket_width.months == 0 && bucket_width.days == 0) {
      if (bucket_width.micros <= 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Period must be greater than 0"));
      }
      return BucketWidthType::CONVERTIBLE_TO_MICROS;
    } else if (bucket_width.months == 0 && bucket_width.micros == 0) {
      if (bucket_width.days <= 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Period must be greater than 0"));
      }
      return BucketWidthType::CONVERTIBLE_TO_DAYS;
    } else if (bucket_width.days == 0 && bucket_width.micros == 0) {
      if (bucket_width.months <= 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Period must be greater than 0"));
      }
      return BucketWidthType::CONVERTIBLE_TO_MONTHS;
    } else if (bucket_width.months == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Day intervals cannot have time component"));
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Month intervals cannot have day or time component"));
    }
  }

  static inline timestamp_tz_t WidthConvertibleToDaysCommon(
    int32_t bucket_width_days, const timestamp_tz_t ts,
    const timestamp_tz_t origin, TZCalendar& calendar) {
    if (!bucket_width_days) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Can't bucket using zero days"));
    }
    const auto sub_days = SubtractFactory(DatePartSpecifier::DAY);

    int64_t ts_days = sub_days(calendar.GetCalendar(), origin, ts);
    int64_t result_days = (ts_days / bucket_width_days) * bucket_width_days;
    if (result_days < std::numeric_limits<int32_t>::min() ||
        result_days > std::numeric_limits<int32_t>::max()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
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
    if (!bucket_width_months) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Can't bucket using zero months"));
    }
    const auto trunc_months = TruncationFactory(DatePartSpecifier::MONTH);
    const auto sub_months = SubtractFactory(DatePartSpecifier::MONTH);

    auto calendar = calendar_p.GetCalendar();
    uint64_t tmp_micros = SetTime(calendar, ts);
    trunc_months(calendar, tmp_micros);
    auto truncated_ts = GetTimeUnsafe(calendar, tmp_micros);

    tmp_micros = SetTime(calendar, origin);
    trunc_months(calendar, tmp_micros);
    auto truncated_origin = GetTimeUnsafe(calendar, tmp_micros);

    int32_t ts_months = NumericCast<int64_t, int32_t>(
      sub_months(calendar, truncated_origin, truncated_ts));  // NOLINT
    auto result_months =
      (ts_months / bucket_width_months) * bucket_width_months;
    if (result_months < std::numeric_limits<int32_t>::min() ||
        result_months > std::numeric_limits<int32_t>::max()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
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

  template<typename TA, typename TB, typename TR, typename OP>
  static void ExecuteBinary(DataChunk& args, ExpressionState& state,
                            Vector& result) {
    D_ASSERT(args.ColumnCount() == 2);

    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<BindData>(*func_expr.BindInfo());
    CalendarPtr calendar(info.calendar->Copy());

    BinaryExecutor::Execute<TA, TB, TR>(
      args.data[0], args.data[1], result, [&](TA left, TB right) {
        return OP::template Operation<TA, TB, TR>(left, right, calendar);
      });
  }

  template<typename TA, typename TB, typename TC, typename TR, typename OP>
  static void ExecuteTernary(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    D_ASSERT(args.ColumnCount() == 3);

    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<BindData>(*func_expr.BindInfo());
    CalendarPtr calendar(info.calendar->Copy());

    TernaryExecutor::Execute<TA, TB, TC, TR>(
      args.data[0], args.data[1], args.data[2], result,
      [&](TA ta, TB tb, TC tc) {
        return OP::template Operation<TA, TB, TC, TR>(
          args.data[0], args.data[1], args.data[2], calendar.get());
      });
  }

  struct WidthConvertibleToMicrosBinaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts) {
      if (!ts.IsFinite()) {
        return ts;
      }
      const timestamp_tz_t origin(DEFAULT_ORIGIN_MICROS_1);
      return ZonedTimeBucket::FixedWidth(bucket_width.micros, ts, origin);
    }
  };

  struct WidthConvertibleToDaysBinaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts,
                                           TZCalendar& calendar) {
      if (!ts.IsFinite()) {
        return ts;
      }
      const timestamp_tz_t origin(DEFAULT_ORIGIN_MICROS_1);
      ;
      return WidthConvertibleToDaysCommon(bucket_width.days, ts, origin,
                                          calendar);
    }
  };

  struct WidthConvertibleToMonthsBinaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts,
                                           TZCalendar& calendar) {
      if (!ts.IsFinite()) {
        return ts;
      }
      const timestamp_tz_t origin(DEFAULT_ORIGIN_MICROS_2);
      return WidthConvertibleToMonthsCommon(bucket_width.months, ts, origin,
                                            calendar);
    }
  };

  struct BinaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts,
                                           TZCalendar& calendar) {
      BucketWidthType bucket_width_type =
        ClassifyBucketWidthErrorThrow(bucket_width);
      switch (bucket_width_type) {
        case BucketWidthType::CONVERTIBLE_TO_MICROS:
          return WidthConvertibleToMicrosBinaryOperator::Operation(bucket_width,
                                                                   ts);
        case BucketWidthType::CONVERTIBLE_TO_DAYS:
          return WidthConvertibleToDaysBinaryOperator::Operation(bucket_width,
                                                                 ts, calendar);
        case BucketWidthType::CONVERTIBLE_TO_MONTHS:
          return WidthConvertibleToMonthsBinaryOperator::Operation(
            bucket_width, ts, calendar);
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Bucket type not implemented for ICU TIME_BUCKET"));
      }
    }
  };

  struct OffsetWidthConvertibleToMicrosTernaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts, interval_t offset,
                                           TZCalendar& calendar) {
      if (!ts.IsFinite()) {
        return ts;
      }
      const timestamp_tz_t origin(DEFAULT_ORIGIN_MICROS_1);
      return Add(calendar,
                 ZonedTimeBucket::FixedWidth(bucket_width.micros,
                                             Sub(calendar, ts, offset), origin),
                 offset);
    }
  };

  struct OffsetWidthConvertibleToDaysTernaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts, interval_t offset,
                                           TZCalendar& calendar) {
      if (!ts.IsFinite()) {
        return ts;
      }
      const timestamp_tz_t origin(DEFAULT_ORIGIN_MICROS_1);
      return Add(
        calendar,
        WidthConvertibleToDaysCommon(
          bucket_width.days, Sub(calendar, ts, offset), origin, calendar),
        offset);
    }
  };

  struct OffsetWidthConvertibleToMonthsTernaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts, interval_t offset,
                                           TZCalendar& calendar) {
      if (!ts.IsFinite()) {
        return ts;
      }
      const timestamp_tz_t origin(DEFAULT_ORIGIN_MICROS_2);
      return Add(
        calendar,
        WidthConvertibleToMonthsCommon(
          bucket_width.months, Sub(calendar, ts, offset), origin, calendar),
        offset);
    }
  };

  struct OffsetTernaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts, interval_t offset,
                                           TZCalendar& calendar) {
      BucketWidthType bucket_width_type =
        ClassifyBucketWidthErrorThrow(bucket_width);
      switch (bucket_width_type) {
        case BucketWidthType::CONVERTIBLE_TO_MICROS:
          return OffsetWidthConvertibleToMicrosTernaryOperator::Operation(
            bucket_width, ts, offset, calendar);
        case BucketWidthType::CONVERTIBLE_TO_DAYS:
          return OffsetWidthConvertibleToDaysTernaryOperator::Operation(
            bucket_width, ts, offset, calendar);
        case BucketWidthType::CONVERTIBLE_TO_MONTHS:
          return OffsetWidthConvertibleToMonthsTernaryOperator::Operation(
            bucket_width, ts, offset, calendar);
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Bucket type not implemented for ICU TIME_BUCKET"));
      }
    }
  };

  struct OriginWidthConvertibleToMicrosTernaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts,
                                           timestamp_tz_t origin) {
      if (!ts.IsFinite()) {
        return ts;
      }
      return ZonedTimeBucket::FixedWidth(bucket_width.micros, ts, origin);
    }
  };

  struct OriginWidthConvertibleToDaysTernaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts,
                                           timestamp_tz_t origin,
                                           TZCalendar& calendar) {
      if (!ts.IsFinite()) {
        return ts;
      }
      return WidthConvertibleToDaysCommon(bucket_width.days, ts, origin,
                                          calendar);
    }
  };

  struct OriginWidthConvertibleToMonthsTernaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts,
                                           timestamp_tz_t origin,
                                           TZCalendar& calendar) {
      if (!ts.IsFinite()) {
        return ts;
      }
      return WidthConvertibleToMonthsCommon(bucket_width.months, ts, origin,
                                            calendar);
    }
  };

  struct OriginTernaryOperator {
    static inline std::optional<timestamp_tz_t> Operation(
      interval_t bucket_width, timestamp_tz_t ts, timestamp_tz_t origin,
      TZCalendar& calendar) {
      if (!origin.IsFinite()) {
        return std::nullopt;
      }
      BucketWidthType bucket_width_type =
        ClassifyBucketWidthErrorThrow(bucket_width);
      switch (bucket_width_type) {
        case BucketWidthType::CONVERTIBLE_TO_MICROS:
          return OriginWidthConvertibleToMicrosTernaryOperator::Operation(
            bucket_width, ts, origin);
        case BucketWidthType::CONVERTIBLE_TO_DAYS:
          return OriginWidthConvertibleToDaysTernaryOperator::Operation(
            bucket_width, ts, origin, calendar);
        case BucketWidthType::CONVERTIBLE_TO_MONTHS:
          return OriginWidthConvertibleToMonthsTernaryOperator::Operation(
            bucket_width, ts, origin, calendar);
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Bucket type not implemented for ICU TIME_BUCKET"));
      }
    }
  };

  struct TimeZoneTernaryOperator {
    static inline timestamp_tz_t Operation(interval_t bucket_width,
                                           timestamp_tz_t ts, string_t tz,
                                           CalendarCacheState& cache) {
      auto& calendar_p = cache.GetTZCalendar(tz);
      auto calendar = calendar_p.GetCalendar();

      timestamp_tz_t origin;
      BucketWidthType bucket_width_type =
        ClassifyBucketWidthErrorThrow(bucket_width);
      switch (bucket_width_type) {
        case BucketWidthType::CONVERTIBLE_TO_MICROS:
          origin = ICUDateFunc::FromNaive(
            calendar,
            Timestamp::FromEpochMicroSeconds(DEFAULT_ORIGIN_MICROS_1));
          return OriginWidthConvertibleToMicrosTernaryOperator::Operation(
            bucket_width, ts, origin);
        case BucketWidthType::CONVERTIBLE_TO_DAYS:
          origin = ICUDateFunc::FromNaive(
            calendar,
            Timestamp::FromEpochMicroSeconds(DEFAULT_ORIGIN_MICROS_1));
          return OriginWidthConvertibleToDaysTernaryOperator::Operation(
            bucket_width, ts, origin, calendar_p);
        case BucketWidthType::CONVERTIBLE_TO_MONTHS:
          origin = ICUDateFunc::FromNaive(
            calendar,
            Timestamp::FromEpochMicroSeconds(DEFAULT_ORIGIN_MICROS_2));
          return OriginWidthConvertibleToMonthsTernaryOperator::Operation(
            bucket_width, ts, origin, calendar_p);
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Bucket type not implemented for ICU TIME_BUCKET"));
      }
    }
  };

  static void ICUTimeBucketFunction(DataChunk& args, ExpressionState& state,
                                    Vector& result) {
    D_ASSERT(args.ColumnCount() == 2);

    auto& cache = downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));
    const auto& bucket_width_arg = args.data[0];
    const auto& ts_arg = args.data[1];
    if (ICUTimeBucketFast::TryBinary(args, result)) {
      return;
    }

    auto& calendar = cache.GetTZCalendar(string_t("UTC"));

    if (bucket_width_arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (ConstantVector::IsNull(bucket_width_arg)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("ICUTimeBucket called with constant NULL bucket"));
      }
      interval_t bucket_width =
        *ConstantVector::GetData<interval_t>(bucket_width_arg);
      BucketWidthType bucket_width_type = ClassifyBucketWidth(bucket_width);
      switch (bucket_width_type) {
        case BucketWidthType::CONVERTIBLE_TO_MICROS:
          BinaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t>(
            bucket_width_arg, ts_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts) {
              return WidthConvertibleToMicrosBinaryOperator::Operation(
                bucket_width, ts);
            });
          break;
        case BucketWidthType::CONVERTIBLE_TO_DAYS:
          BinaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t>(
            bucket_width_arg, ts_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts) {
              return WidthConvertibleToDaysBinaryOperator::Operation(
                bucket_width, ts, calendar);
            });
          break;
        case BucketWidthType::CONVERTIBLE_TO_MONTHS:
          BinaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t>(
            bucket_width_arg, ts_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts) {
              return WidthConvertibleToMonthsBinaryOperator::Operation(
                bucket_width, ts, calendar);
            });
          break;
        case BucketWidthType::UNCLASSIFIED:
          BinaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t>(
            bucket_width_arg, ts_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts) {
              return BinaryOperator::Operation(bucket_width, ts, calendar);
            });
          break;
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Bucket type not implemented for ICU TIME_BUCKET"));
      }
    } else {
      BinaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t>(
        bucket_width_arg, ts_arg, result,
        [&](interval_t bucket_width, timestamp_tz_t ts) {
          return BinaryOperator::Operation(bucket_width, ts, calendar);
        });
    }
  }

  static void ICUTimeBucketOffsetFunction(DataChunk& args,
                                          ExpressionState& state,
                                          Vector& result) {
    D_ASSERT(args.ColumnCount() == 3);

    auto& cache = downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));
    const auto& bucket_width_arg = args.data[0];
    const auto& ts_arg = args.data[1];
    const auto& offset_arg = args.data[2];
    if (ICUTimeBucketFast::TryOffset(args, result)) {
      return;
    }

    auto& calendar = cache.GetTZCalendar(string_t("UTC"));

    if (bucket_width_arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (ConstantVector::IsNull(bucket_width_arg)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("ICUTimeBucketOffset called with constant NULL bucket"));
      }
      interval_t bucket_width =
        *ConstantVector::GetData<interval_t>(bucket_width_arg);
      BucketWidthType bucket_width_type = ClassifyBucketWidth(bucket_width);
      switch (bucket_width_type) {
        case BucketWidthType::CONVERTIBLE_TO_MICROS:
          TernaryExecutor::Execute<interval_t, timestamp_tz_t, interval_t,
                                   timestamp_tz_t>(
            bucket_width_arg, ts_arg, offset_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts, interval_t offset) {
              return OffsetWidthConvertibleToMicrosTernaryOperator::Operation(
                bucket_width, ts, offset, calendar);
            });
          break;
        case BucketWidthType::CONVERTIBLE_TO_DAYS:
          TernaryExecutor::Execute<interval_t, timestamp_tz_t, interval_t,
                                   timestamp_tz_t>(
            bucket_width_arg, ts_arg, offset_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts, interval_t offset) {
              return OffsetWidthConvertibleToDaysTernaryOperator::Operation(
                bucket_width, ts, offset, calendar);
            });
          break;
        case BucketWidthType::CONVERTIBLE_TO_MONTHS:
          TernaryExecutor::Execute<interval_t, timestamp_tz_t, interval_t,
                                   timestamp_tz_t>(
            bucket_width_arg, ts_arg, offset_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts, interval_t offset) {
              return OffsetWidthConvertibleToMonthsTernaryOperator::Operation(
                bucket_width, ts, offset, calendar);
            });
          break;
        case BucketWidthType::UNCLASSIFIED:
          TernaryExecutor::Execute<interval_t, timestamp_tz_t, interval_t,
                                   timestamp_tz_t>(
            bucket_width_arg, ts_arg, offset_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts, interval_t offset) {
              return OffsetTernaryOperator::Operation(bucket_width, ts, offset,
                                                      calendar);
            });
          break;
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Bucket type not implemented for ICU TIME_BUCKET"));
      }
    } else {
      TernaryExecutor::Execute<interval_t, timestamp_tz_t, interval_t,
                               timestamp_tz_t>(
        bucket_width_arg, ts_arg, offset_arg, result,
        [&](interval_t bucket_width, timestamp_tz_t ts, interval_t offset) {
          return OffsetTernaryOperator::Operation(bucket_width, ts, offset,
                                                  calendar);
        });
    }
  }

  static void ICUTimeBucketOriginFunction(DataChunk& args,
                                          ExpressionState& state,
                                          Vector& result) {
    D_ASSERT(args.ColumnCount() == 3);

    auto& cache = downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));
    const auto& bucket_width_arg = args.data[0];
    const auto& ts_arg = args.data[1];
    const auto& origin_arg = args.data[2];
    if (ICUTimeBucketFast::TryOrigin(args, result)) {
      return;
    }

    auto& calendar = cache.GetTZCalendar(string_t("UTC"));

    if (bucket_width_arg.GetVectorType() == VectorType::CONSTANT_VECTOR &&
        origin_arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (ConstantVector::IsNull(bucket_width_arg) ||
          ConstantVector::IsNull(origin_arg) ||
          !Value::IsFinite(
            *ConstantVector::GetData<timestamp_tz_t>(origin_arg))) {
        ConstantVector::SetNull(result, count_t(args.size()));
      } else {
        interval_t bucket_width =
          *ConstantVector::GetData<interval_t>(bucket_width_arg);
        BucketWidthType bucket_width_type = ClassifyBucketWidth(bucket_width);
        switch (bucket_width_type) {
          case BucketWidthType::CONVERTIBLE_TO_MICROS:
            TernaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t,
                                     timestamp_tz_t>(
              bucket_width_arg, ts_arg, origin_arg, result,
              [&](interval_t bucket_width, timestamp_tz_t ts,
                  timestamp_tz_t origin) {
                return OriginWidthConvertibleToMicrosTernaryOperator::Operation(
                  bucket_width, ts, origin);
              });
            break;
          case BucketWidthType::CONVERTIBLE_TO_DAYS:
            TernaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t,
                                     timestamp_tz_t>(
              bucket_width_arg, ts_arg, origin_arg, result,
              [&](interval_t bucket_width, timestamp_tz_t ts,
                  timestamp_tz_t origin) {
                return OriginWidthConvertibleToDaysTernaryOperator::Operation(
                  bucket_width, ts, origin, calendar);
              });
            break;
          case BucketWidthType::CONVERTIBLE_TO_MONTHS:
            TernaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t,
                                     timestamp_tz_t>(
              bucket_width_arg, ts_arg, origin_arg, result,
              [&](interval_t bucket_width, timestamp_tz_t ts,
                  timestamp_tz_t origin) {
                return OriginWidthConvertibleToMonthsTernaryOperator::Operation(
                  bucket_width, ts, origin, calendar);
              });
            break;
          case BucketWidthType::UNCLASSIFIED:
            TernaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t,
                                     timestamp_tz_t>(
              bucket_width_arg, ts_arg, origin_arg, result,
              [&](interval_t bucket_width, timestamp_tz_t ts,
                  timestamp_tz_t origin) -> std::optional<timestamp_tz_t> {
                return OriginTernaryOperator::Operation(bucket_width, ts,
                                                        origin, calendar);
              });
            break;
          default:
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
              ERR_MSG("Bucket type not implemented for ICU TIME_BUCKET"));
        }
      }
    } else {
      TernaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t,
                               timestamp_tz_t>(
        bucket_width_arg, ts_arg, origin_arg, result,
        [&](interval_t bucket_width, timestamp_tz_t ts,
            timestamp_tz_t origin) -> std::optional<timestamp_tz_t> {
          return OriginTernaryOperator::Operation(bucket_width, ts, origin,
                                                  calendar);
        });
    }
  }

  static void ICUTimeBucketTimeZoneFunction(DataChunk& args,
                                            ExpressionState& state,
                                            Vector& result) {
    D_ASSERT(args.ColumnCount() == 3);

    auto& cache = downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));
    const auto& bucket_width_arg = args.data[0];
    const auto& ts_arg = args.data[1];
    const auto& tz_arg = args.data[2];

    if (ICUTimeBucketFast::TryTimeZone(args, result)) {
      return;
    }

    if (bucket_width_arg.GetVectorType() == VectorType::CONSTANT_VECTOR &&
        tz_arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (ConstantVector::IsNull(bucket_width_arg) ||
          ConstantVector::IsNull(tz_arg)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("ICUTimeBucketTimeZone called with constant "
                                "NULL bucket width or tz"));
      }
      interval_t bucket_width =
        *ConstantVector::GetData<interval_t>(bucket_width_arg);
      auto& calendar =
        cache.GetTZCalendar(*ConstantVector::GetData<string_t>(tz_arg));
      timestamp_tz_t origin;
      BucketWidthType bucket_width_type = ClassifyBucketWidth(bucket_width);
      switch (bucket_width_type) {
        case BucketWidthType::CONVERTIBLE_TO_MICROS:
          origin = ICUDateFunc::FromNaive(
            calendar.GetCalendar(),
            Timestamp::FromEpochMicroSeconds(DEFAULT_ORIGIN_MICROS_1));
          BinaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t>(
            bucket_width_arg, ts_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts) {
              return OriginWidthConvertibleToMicrosTernaryOperator::Operation(
                bucket_width, ts, origin);
            });
          break;
        case BucketWidthType::CONVERTIBLE_TO_DAYS:
          origin = ICUDateFunc::FromNaive(
            calendar.GetCalendar(),
            Timestamp::FromEpochMicroSeconds(DEFAULT_ORIGIN_MICROS_1));
          BinaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t>(
            bucket_width_arg, ts_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts) {
              return OriginWidthConvertibleToDaysTernaryOperator::Operation(
                bucket_width, ts, origin, calendar);
            });
          break;
        case BucketWidthType::CONVERTIBLE_TO_MONTHS:
          origin = ICUDateFunc::FromNaive(
            calendar.GetCalendar(),
            Timestamp::FromEpochMicroSeconds(DEFAULT_ORIGIN_MICROS_2));
          BinaryExecutor::Execute<interval_t, timestamp_tz_t, timestamp_tz_t>(
            bucket_width_arg, ts_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts) {
              return OriginWidthConvertibleToMonthsTernaryOperator::Operation(
                bucket_width, ts, origin, calendar);
            });
          break;
        case BucketWidthType::UNCLASSIFIED:
          TernaryExecutor::Execute<interval_t, timestamp_tz_t, string_t,
                                   timestamp_tz_t>(
            bucket_width_arg, ts_arg, tz_arg, result,
            [&](interval_t bucket_width, timestamp_tz_t ts, string_t tz) {
              return TimeZoneTernaryOperator::Operation(bucket_width, ts, tz,
                                                        cache);
            });
          break;
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Bucket type not implemented for ICU TIME_BUCKET"));
      }
    } else {
      TernaryExecutor::Execute<interval_t, timestamp_tz_t, string_t,
                               timestamp_tz_t>(
        bucket_width_arg, ts_arg, tz_arg, result,
        [&](interval_t bucket_width, timestamp_tz_t ts, string_t tz) {
          return TimeZoneTernaryOperator::Operation(bucket_width, ts, tz,
                                                    cache);
        });
    }
  }

  static void ICUTimeBucketTimeZoneOriginFunction(DataChunk& args,
                                                  ExpressionState& state,
                                                  Vector& result) {
    D_ASSERT(args.ColumnCount() == 4);

    auto& cache = downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));
    if (ICUTimeBucketFast::TryTimeZoneOrigin(args, result)) {
      return;
    }

    VariadicExecutor::Execute<timestamp_tz_t, interval_t, timestamp_tz_t,
                              string_t, timestamp_tz_t>(
      args, result,
      [&](interval_t bucket_width, timestamp_tz_t ts, string_t tz,
          timestamp_tz_t origin) -> std::optional<timestamp_tz_t> {
        return OriginTernaryOperator::Operation(bucket_width, ts, origin,
                                                cache.GetTZCalendar(tz));
      });
  }

  static std::unique_ptr<FunctionData> BindOffset(
    BindScalarFunctionInput& input) {
    CheckOrderUnderShift(input, 2, DayLength::Fixed);
    return Bind(input);
  }

  static void AddTimeBucketFunction(BuiltinFunctions& loader) {
    ScalarFunctionSet set("time_bucket");
    ScalarFunction base_fun({}, LogicalType::TIMESTAMP_TZ,
                            ICUTimeBucketFunction, Bind);
    base_fun.GetSignature()
      .AddParameter("bucket_width", LogicalType::INTERVAL)
      .AddParameter("timestamp", LogicalType::TIMESTAMP_TZ);
    set.AddFunction(base_fun);
    ScalarFunction offset_fun({}, LogicalType::TIMESTAMP_TZ,
                              ICUTimeBucketOffsetFunction, BindOffset);
    offset_fun.GetSignature()
      .AddParameter("bucket_width", LogicalType::INTERVAL)
      .AddParameter("timestamp", LogicalType::TIMESTAMP_TZ)
      .AddParameter("offset", LogicalType::INTERVAL);
    set.AddFunction(offset_fun);
    ScalarFunction origin_fun({}, LogicalType::TIMESTAMP_TZ,
                              ICUTimeBucketOriginFunction, Bind);
    origin_fun.GetSignature()
      .AddParameter("bucket_width", LogicalType::INTERVAL)
      .AddParameter("timestamp", LogicalType::TIMESTAMP_TZ)
      .AddParameter("origin", LogicalType::TIMESTAMP_TZ);
    set.AddFunction(origin_fun);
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
