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

#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/function/scalar/date/bucket_batch.hpp"
#include "server/function/scalar/date/date_bucket_rewrite.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/function/scalar/date/interval_shift.hpp"
#include "server/function/scalar/timestamptz/zoned_date_functions.hpp"

namespace duckdb {
namespace {

template<typename T>
timestamp_t ToBucketTimestamp(const T& t) {
  return Cast::template Operation<T, timestamp_t>(t);
}

template<>
timestamp_t ToBucketTimestamp(const dtime_t& t) {
  return Timestamp::FromDatetime(date_t::epoch(), t);
}

template<typename T>
bool TryToBucketTimestamp(const T& t, timestamp_t& result) {
  return TryCast::Operation(t, result);
}

template<>
bool TryToBucketTimestamp(const dtime_t& t, timestamp_t& result) {
  result = timestamp_t(t.value);
  return true;
}

template<typename T>
date_t ToBucketDate(const T& t) {
  return Cast::template Operation<T, date_t>(t);
}

template<>
date_t ToBucketDate(const dtime_t& t) {
  return date_t::epoch();
}

template<typename T>
T FromBucketTimestamp(const timestamp_t& t) {
  return Cast::template Operation<timestamp_t, T>(t);
}

template<>
dtime_t FromBucketTimestamp(const timestamp_t& t) {
  return Timestamp::GetTime(t);
}

template<typename T>
T FromBucketDate(const date_t& t) {
  return Cast::template Operation<date_t, T>(t);
}

template<>
dtime_t FromBucketDate(const date_t& t) {
  return dtime_t(0);
}

struct TimeBucket {
  constexpr static const int64_t DEFAULT_ORIGIN_MICROS =
    DateTrunc::BUCKET_ORIGIN_MICROS;
  constexpr static const int32_t DEFAULT_ORIGIN_MONTHS =
    DateTrunc::BUCKET_ORIGIN_MONTHS;

  enum struct BucketWidthType : uint8_t {
    CONVERTIBLE_TO_MICROS,
    CONVERTIBLE_TO_MONTHS,
    UNCLASSIFIED,
  };

  static inline BucketWidthType ClassifyBucketWidth(
    const interval_t bucket_width) {
    if (bucket_width.months == 0 && Interval::GetMicro(bucket_width) > 0) {
      return BucketWidthType::CONVERTIBLE_TO_MICROS;
    } else if (bucket_width.months > 0 && bucket_width.days == 0 &&
               bucket_width.micros == 0) {
      return BucketWidthType::CONVERTIBLE_TO_MONTHS;
    } else {
      return BucketWidthType::UNCLASSIFIED;
    }
  }

  static inline BucketWidthType ClassifyBucketWidthErrorThrow(
    const interval_t bucket_width) {
    if (bucket_width.months == 0) {
      int64_t bucket_width_micros = Interval::GetMicro(bucket_width);
      if (bucket_width_micros <= 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Period must be greater than 0"));
      }
      return BucketWidthType::CONVERTIBLE_TO_MICROS;
    } else if (bucket_width.months != 0 && bucket_width.days == 0 &&
               bucket_width.micros == 0) {
      if (bucket_width.months < 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Period must be greater than 0"));
      }
      return BucketWidthType::CONVERTIBLE_TO_MONTHS;
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Month intervals cannot have day or time component"));
    }
  }

  template<typename T>
  static inline int32_t EpochMonths(T ts) {
    date_t ts_date = Cast::template Operation<T, date_t>(ts);
    return (Date::ExtractYear(ts_date) - 1970) * 12 +
           Date::ExtractMonth(ts_date) - 1;
  }

  static inline timestamp_t WidthConvertibleToMicrosCommon(
    int64_t bucket_width_micros, int64_t ts_micros, int64_t origin_micros) {
    int64_t past = DateTrunc::FloorMod(ts_micros, bucket_width_micros) -
                   DateTrunc::FloorMod(origin_micros, bucket_width_micros);
    if (past < 0) {
      past += bucket_width_micros;
    }
    timestamp_t result;
    if (!TrySubtractOperator::Operation(ts_micros, past, result.value) ||
        !result.IsFinite()) {
      DateTrunc::ThrowOutOfRange();
    }
    return result;
  }

  static inline date_t WidthConvertibleToMonthsCommon(
    int32_t bucket_width_months, int32_t ts_months, int32_t origin_months) {
    origin_months %= bucket_width_months;
    ts_months =
      SubtractOperatorOverflowCheck::Operation<int32_t, int32_t, int32_t>(
        ts_months, origin_months);

    int32_t result_months =
      (ts_months / bucket_width_months) * bucket_width_months;
    if (ts_months < 0 && ts_months % bucket_width_months != 0) {
      result_months =
        SubtractOperatorOverflowCheck::Operation<int32_t, int32_t, int32_t>(
          result_months, bucket_width_months);
    }
    result_months =
      AddOperatorOverflowCheck::Operation<int32_t, int32_t, int32_t>(
        result_months, origin_months);

    int32_t year = (result_months < 0 && result_months % 12 != 0)
                     ? 1970 + result_months / 12 - 1
                     : 1970 + result_months / 12;
    int32_t month = (result_months < 0 && result_months % 12 != 0)
                      ? result_months % 12 + 13
                      : result_months % 12 + 1;

    return Date::FromDate(year, month, 1);
  }

  struct WidthConvertibleToMicrosBinaryOperator {
    template<typename TA, typename TB, typename TR>
    static inline TR Operation(TA bucket_width, TB ts) {
      if (!Value::IsFinite(ts)) {
        return Cast::template Operation<TB, TR>(ts);
      }
      int64_t bucket_width_micros = Interval::GetMicro(bucket_width);
      int64_t ts_micros =
        Timestamp::GetEpochMicroSeconds(ToBucketTimestamp<TB>(ts));
      return FromBucketTimestamp<TR>(WidthConvertibleToMicrosCommon(
        bucket_width_micros, ts_micros, DEFAULT_ORIGIN_MICROS));
    }
  };

  struct WidthConvertibleToMonthsBinaryOperator {
    template<typename TA, typename TB, typename TR>
    static inline TR Operation(TA bucket_width, TB ts) {
      if (!Value::IsFinite(ts)) {
        return Cast::template Operation<TB, TR>(ts);
      }
      int32_t ts_months = EpochMonths(ToBucketDate(ts));
      return FromBucketDate<TR>(WidthConvertibleToMonthsCommon(
        bucket_width.months, ts_months, DEFAULT_ORIGIN_MONTHS));
    }
  };

  struct BinaryOperator {
    template<typename TA, typename TB, typename TR>
    static inline TR Operation(TA bucket_width, TB ts) {
      BucketWidthType bucket_width_type =
        ClassifyBucketWidthErrorThrow(bucket_width);
      switch (bucket_width_type) {
        case BucketWidthType::CONVERTIBLE_TO_MICROS:
          return WidthConvertibleToMicrosBinaryOperator::Operation<TA, TB, TR>(
            bucket_width, ts);
        case BucketWidthType::CONVERTIBLE_TO_MONTHS:
          return WidthConvertibleToMonthsBinaryOperator::Operation<TA, TB, TR>(
            bucket_width, ts);
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Bucket type not implemented for TIME_BUCKET"));
      }
    }
  };

  struct OffsetWidthConvertibleToMicrosTernaryOperator {
    template<typename TA, typename TB, typename TC, typename TR>
    static inline TR Operation(TA bucket_width, TB ts, TC offset) {
      if (!Value::IsFinite(ts)) {
        return Cast::template Operation<TB, TR>(ts);
      }
      int64_t bucket_width_micros = Interval::GetMicro(bucket_width);
      int64_t ts_micros = Timestamp::GetEpochMicroSeconds(
        Interval::Add(ToBucketTimestamp(ts), Interval::Invert(offset)));
      return FromBucketTimestamp<TR>(
        Interval::Add(WidthConvertibleToMicrosCommon(
                        bucket_width_micros, ts_micros, DEFAULT_ORIGIN_MICROS),
                      offset));
    }
  };

  struct OffsetWidthConvertibleToMonthsTernaryOperator {
    template<typename TA, typename TB, typename TC, typename TR>
    static inline TR Operation(TA bucket_width, TB ts, TC offset) {
      if (!Value::IsFinite(ts)) {
        return Cast::template Operation<TB, TR>(ts);
      }
      int32_t ts_months = EpochMonths(
        Interval::Add(ToBucketTimestamp(ts), Interval::Invert(offset)));
      return FromBucketTimestamp<TR>(
        Interval::Add(ToBucketTimestamp(WidthConvertibleToMonthsCommon(
                        bucket_width.months, ts_months, DEFAULT_ORIGIN_MONTHS)),
                      offset));
    }
  };

  struct OffsetTernaryOperator {
    template<typename TA, typename TB, typename TC, typename TR>
    static inline TR Operation(TA bucket_width, TB ts, TC offset) {
      BucketWidthType bucket_width_type =
        ClassifyBucketWidthErrorThrow(bucket_width);
      switch (bucket_width_type) {
        case BucketWidthType::CONVERTIBLE_TO_MICROS:
          return OffsetWidthConvertibleToMicrosTernaryOperator::Operation<
            TA, TB, TC, TR>(bucket_width, ts, offset);
        case BucketWidthType::CONVERTIBLE_TO_MONTHS:
          return OffsetWidthConvertibleToMonthsTernaryOperator::Operation<
            TA, TB, TC, TR>(bucket_width, ts, offset);
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Bucket type not implemented for TIME_BUCKET"));
      }
    }
  };

  struct OriginWidthConvertibleToMicrosTernaryOperator {
    template<typename TA, typename TB, typename TC, typename TR>
    static inline TR Operation(TA bucket_width, TB ts, TC origin) {
      if (!Value::IsFinite(ts)) {
        return Cast::template Operation<TB, TR>(ts);
      }
      int64_t bucket_width_micros = Interval::GetMicro(bucket_width);
      int64_t ts_micros =
        Timestamp::GetEpochMicroSeconds(ToBucketTimestamp(ts));
      int64_t origin_micros =
        Timestamp::GetEpochMicroSeconds(ToBucketTimestamp(origin));
      return FromBucketTimestamp<TR>(WidthConvertibleToMicrosCommon(
        bucket_width_micros, ts_micros, origin_micros));
    }
  };

  struct OriginWidthConvertibleToMonthsTernaryOperator {
    template<typename TA, typename TB, typename TC, typename TR>
    static inline TR Operation(TA bucket_width, TB ts, TC origin) {
      if (!Value::IsFinite(ts)) {
        return Cast::template Operation<TB, TR>(ts);
      }
      int32_t ts_months = EpochMonths(ToBucketDate(ts));
      int32_t origin_months = EpochMonths(ToBucketDate(origin));
      return FromBucketDate<TR>(WidthConvertibleToMonthsCommon(
        bucket_width.months, ts_months, origin_months));
    }
  };

  struct OriginTernaryOperator {
    template<typename TA, typename TB, typename TC, typename TR>
    static inline std::optional<TR> Operation(TA bucket_width, TB ts,
                                              TC origin) {
      if (!Value::IsFinite(origin)) {
        return std::nullopt;
      }
      BucketWidthType bucket_width_type =
        ClassifyBucketWidthErrorThrow(bucket_width);
      switch (bucket_width_type) {
        case BucketWidthType::CONVERTIBLE_TO_MICROS:
          return OriginWidthConvertibleToMicrosTernaryOperator::Operation<
            TA, TB, TC, TR>(bucket_width, ts, origin);
        case BucketWidthType::CONVERTIBLE_TO_MONTHS:
          return OriginWidthConvertibleToMonthsTernaryOperator::Operation<
            TA, TB, TC, TR>(bucket_width, ts, origin);
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Bucket type not implemented for TIME_BUCKET"));
      }
    }
  };
};

template<typename T>
void TimeBucketFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  D_ASSERT(args.ColumnCount() == 2);

  const auto& bucket_width_arg = args.data[0];
  const auto& ts_arg = args.data[1];

  if (bucket_width_arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    if (ConstantVector::IsNull(bucket_width_arg)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("DateSub called with constant NULL part"));
    }
    const auto bucket_width =
      *ConstantVector::GetData<interval_t>(bucket_width_arg);
    const auto bucket = [&](T ts) {
      return TimeBucket::BinaryOperator::Operation<interval_t, T, T>(
        bucket_width, ts);
    };
    UnaryExecutor::Execute<T, T>(
      ts_arg, result, args.size(),
      absl::Overload{bucket,
                     BucketStartBatch(DateTrunc::BucketUnit(bucket_width))});
  } else {
    BinaryExecutor::Execute<interval_t, T, T>(
      bucket_width_arg, ts_arg, result,
      TimeBucket::BinaryOperator::Operation<interval_t, T, T>);
  }
}

template<typename T>
void TimeBucketOffsetFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  D_ASSERT(args.ColumnCount() == 3);

  const auto& bucket_width_arg = args.data[0];
  const auto& ts_arg = args.data[1];
  const auto& offset_arg = args.data[2];

  const bool constant_width =
    bucket_width_arg.GetVectorType() == VectorType::CONSTANT_VECTOR;
  if (constant_width && ConstantVector::IsNull(bucket_width_arg)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("TimeBucketOffset called with constant NULL bucket width"));
  }
  if (constant_width &&
      offset_arg.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      !ConstantVector::IsNull(offset_arg)) {
    const auto bucket_width =
      *ConstantVector::GetData<interval_t>(bucket_width_arg);
    const auto offset = *ConstantVector::GetData<interval_t>(offset_arg);
    auto unit = DateTrunc::BucketUnit(bucket_width);
    if (unit && !DateTrunc::TryShift(*unit, offset)) {
      unit.reset();
    }
    const auto bucket = [&](T ts) {
      return TimeBucket::OffsetTernaryOperator::Operation<interval_t, T,
                                                          interval_t, T>(
        bucket_width, ts, offset);
    };
    UnaryExecutor::Execute<T, T>(
      ts_arg, result, args.size(),
      absl::Overload{bucket, BucketStartBatch(unit)});
  } else {
    TernaryExecutor::Execute<interval_t, T, interval_t, T>(
      bucket_width_arg, ts_arg, offset_arg, result,
      TimeBucket::OffsetTernaryOperator::Operation<interval_t, T, interval_t,
                                                   T>);
  }
}

template<typename T>
void TimeBucketOriginFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  D_ASSERT(args.ColumnCount() == 3);

  const auto& bucket_width_arg = args.data[0];
  const auto& ts_arg = args.data[1];
  const auto& origin_arg = args.data[2];

  if (bucket_width_arg.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      origin_arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    if (ConstantVector::IsNull(bucket_width_arg) ||
        ConstantVector::IsNull(origin_arg) ||
        !Value::IsFinite(*ConstantVector::GetData<T>(origin_arg))) {
      ConstantVector::SetNull(result, count_t(args.size()));
    } else {
      const auto bucket_width =
        *ConstantVector::GetData<interval_t>(bucket_width_arg);
      const auto origin = *ConstantVector::GetData<T>(origin_arg);
      auto unit = DateTrunc::BucketUnit(bucket_width);
      timestamp_t origin_ts;
      if (unit && TryToBucketTimestamp(origin, origin_ts)) {
        DateTrunc::SetOrigin(*unit, origin_ts);
      } else {
        unit.reset();
      }
      const auto bucket = [&](T ts) {
        return *TimeBucket::OriginTernaryOperator::Operation<interval_t, T, T,
                                                             T>(bucket_width,
                                                                ts, origin);
      };
      UnaryExecutor::Execute<T, T>(
        ts_arg, result, args.size(),
        absl::Overload{bucket, BucketStartBatch(unit)});
    }
  } else {
    TernaryExecutor::Execute<interval_t, T, T, T>(
      bucket_width_arg, ts_arg, origin_arg, result,
      TimeBucket::OriginTernaryOperator::Operation<interval_t, T, T, T>);
  }
}

std::unique_ptr<FunctionData> BindTimeBucketOffset(
  BindScalarFunctionInput& input) {
  CheckOrderUnderShift(input, 2, DayLength::Fixed);
  return nullptr;
}

}  // namespace

// Names the bucket_width/timestamp/[offset|origin] arguments shared by
// time_bucket's per-type overloads.
static ScalarFunction NameBucketWidthTimestampArguments(
  ScalarFunction fun, const LogicalType& type) {
  fun.GetSignature()
    .AddParameter("bucket_width", LogicalType::INTERVAL)
    .AddParameter("timestamp", type);
  return fun;
}

static ScalarFunction NameBucketWidthTimestampOffsetArguments(
  ScalarFunction fun, const LogicalType& type) {
  fun.GetSignature()
    .AddParameter("bucket_width", LogicalType::INTERVAL)
    .AddParameter("timestamp", type)
    .AddParameter("offset", LogicalType::INTERVAL);
  return fun;
}

static ScalarFunction NameBucketWidthTimestampOriginArguments(
  ScalarFunction fun, const LogicalType& type) {
  fun.GetSignature()
    .AddParameter("bucket_width", LogicalType::INTERVAL)
    .AddParameter("timestamp", type)
    .AddParameter("origin", type);
  return fun;
}

timestamp_tz_t ZonedTimeBucket::FixedWidth(int64_t width,
                                           timestamp_tz_t instant,
                                           timestamp_tz_t origin) {
  return timestamp_tz_t(TimeBucket::WidthConvertibleToMicrosCommon(
    width, instant.value, origin.value));
}

ScalarFunctionSet TimeBucketFun::GetFunctions() {
  ScalarFunctionSet time_bucket;
  time_bucket.AddFunction(NameBucketWidthTimestampArguments(
    ScalarFunction({}, LogicalType::DATE, TimeBucketFunction<date_t>),
    LogicalType::DATE));
  time_bucket.AddFunction(NameBucketWidthTimestampOffsetArguments(
    ScalarFunction({}, LogicalType::DATE, TimeBucketOffsetFunction<date_t>),
    LogicalType::DATE));
  time_bucket.AddFunction(NameBucketWidthTimestampOriginArguments(
    ScalarFunction({}, LogicalType::DATE, TimeBucketOriginFunction<date_t>),
    LogicalType::DATE));

  time_bucket.AddFunction(NameBucketWidthTimestampArguments(
    ScalarFunction({}, LogicalType::TIMESTAMP, TimeBucketFunction<timestamp_t>),
    LogicalType::TIMESTAMP));
  time_bucket.AddFunction(NameBucketWidthTimestampOffsetArguments(
    ScalarFunction({}, LogicalType::TIMESTAMP,
                   TimeBucketOffsetFunction<timestamp_t>),
    LogicalType::TIMESTAMP));
  time_bucket.AddFunction(NameBucketWidthTimestampOriginArguments(
    ScalarFunction({}, LogicalType::TIMESTAMP,
                   TimeBucketOriginFunction<timestamp_t>),
    LogicalType::TIMESTAMP));

  time_bucket.ApplyToFunctions([](ScalarFunction& func) {
    const auto& signature = func.GetSignature();
    if (signature.GetParameterCount() == 3 &&
        signature.GetParameter(2).GetType() == LogicalType::INTERVAL) {
      func.SetBindCallback(BindTimeBucketOffset);
    }
    func.SetArgProperties(1, ArgProperties().NonDecreasing());
    func.SetBucketRewriteCallback(TimeBucketBucketRewrite);
  });

  // Not monotonic (wraps)
  auto time_of_day = NameBucketWidthTimestampArguments(
    ScalarFunction({}, LogicalType::TIME, TimeBucketFunction<dtime_t>),
    LogicalType::TIME);
  time_of_day.SetBucketRewriteCallback(TimeBucketBucketRewrite);
  time_bucket.AddFunction(time_of_day);
  time_bucket.AddFunction(NameBucketWidthTimestampOffsetArguments(
    ScalarFunction({}, LogicalType::TIME, TimeBucketOffsetFunction<dtime_t>),
    LogicalType::TIME));
  time_bucket.AddFunction(NameBucketWidthTimestampOriginArguments(
    ScalarFunction({}, LogicalType::TIME, TimeBucketOriginFunction<dtime_t>),
    LogicalType::TIME));

  time_bucket.SetFallible();

  return time_bucket;
}

}  // namespace duckdb
