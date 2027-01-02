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

#include <array>
#include <optional>
#include <type_traits>

#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/common_errors.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/function/scalar/date/bucket_batch.hpp"
#include "server/function/scalar/date/date_bucket_rewrite.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/function/scalar/date/interval_shift.hpp"
#include "server/function/scalar/timestamptz/bucket.hpp"
#include "server/function/scalar/timestamptz/constant_args.hpp"

namespace duckdb {
namespace {

template<typename T>
bool FitsBucketTimestamp(T t) {
  if constexpr (std::is_same_v<T, date_t>) {
    timestamp_t result;
    return TryCast::Operation(t, result);
  } else {
    return true;
  }
}

template<typename T>
timestamp_t ToBucketTimestamp(T t) {
  if constexpr (std::is_same_v<T, date_t>) {
    timestamp_t result;
    if (!TryCast::Operation(t, result)) [[unlikely]] {
      irs::ThrowTimestampOutOfRange();
    }
    return result;
  } else {
    return timestamp_t(t.value);
  }
}

template<typename T>
date_t ToBucketDate(T t) {
  if constexpr (std::is_same_v<T, date_t>) {
    return t;
  } else {
    return Timestamp::GetDate(ToBucketTimestamp(t));
  }
}

template<typename T>
T FromBucketTimestamp(timestamp_t t) {
  if constexpr (std::is_same_v<T, date_t>) {
    return Timestamp::GetDate(t);
  } else if constexpr (std::is_same_v<T, dtime_t>) {
    return Timestamp::GetTime(t);
  } else {
    return T(t);
  }
}

template<typename T>
T FromBucketDate(date_t t) {
  if constexpr (std::is_same_v<T, date_t>) {
    return t;
  } else if constexpr (std::is_same_v<T, dtime_t>) {
    return dtime_t(0);
  } else {
    return T(ToBucketTimestamp(t));
  }
}

struct TimeBucket {
  using Unit = DateTruncUnit::Unit;

  template<typename T>
  static bool IsMixed(const interval_t& width) {
    return std::is_same_v<T, timestamp_tz_t> && width.days != 0 &&
           width.micros != 0;
  }

  template<typename T>
  static std::optional<DateTruncUnit> TryUnit(const interval_t& width) {
    return IsMixed<T>(width) ? std::nullopt : DateTrunc::BucketUnit(width);
  }

  [[noreturn]] static void ThrowInvalidWidth(const interval_t& width,
                                             bool mixed) {
    if (width.months != 0 && (width.days != 0 || width.micros != 0)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Month intervals cannot have day or time component"));
    }
    if (mixed) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Day intervals cannot have time component"));
    }
    [[maybe_unused]] const auto period =
      width.months != 0 ? width.months : Interval::GetMicro(width);
    D_ASSERT(period <= 0);
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("the bucket width of time_bucket() must be greater "
                            "than 0"));
  }

  template<typename T>
  static DateTruncUnit UnitOf(const interval_t& width) {
    const auto unit = TryUnit<T>(width);
    if (!unit) [[unlikely]] {
      ThrowInvalidWidth(width, IsMixed<T>(width));
    }
    return *unit;
  }

  template<typename T>
  static int64_t MonthIndex(T ts) {
    return DateTrunc::MonthIndex(int64_t{ToBucketDate(ts).days});
  }

  template<typename T>
  static T Start(const DateTruncUnit& unit, T ts) {
    if (!Value::IsFinite(ts)) {
      return ts;
    }
    if (unit.unit == Unit::MICROS) {
      return FromBucketTimestamp<T>(DateTrunc::BucketStart(
        ToBucketTimestamp(ts).value, unit.width, unit.anchor));
    }
    const auto months =
      DateTrunc::FloorDiv(MonthIndex(ts) - unit.anchor, unit.width) *
        unit.width +
      unit.anchor;
    const auto year =
      DateTrunc::FloorDiv<int64_t>(months, Interval::MONTHS_PER_YEAR);
    return FromBucketDate<T>(Date::FromDate(
      static_cast<int32_t>(year),
      static_cast<int32_t>(months - year * Interval::MONTHS_PER_YEAR + 1), 1));
  }

  template<typename T>
  static void SetOrigin(DateTruncUnit& unit, T origin) {
    unit.anchor = DateTrunc::FloorMod(unit.unit == Unit::MONTHS
                                        ? MonthIndex(origin)
                                        : ToBucketTimestamp(origin).value,
                                      unit.width);
  }

  template<typename T>
  static T WithOffset(const interval_t& width, T ts, const interval_t& offset) {
    const auto unit = UnitOf<T>(width);
    if (!Value::IsFinite(ts)) {
      return ts;
    }
    const auto shifted =
      Interval::Add(ToBucketTimestamp(ts), Interval::Invert(offset));
    return FromBucketTimestamp<T>(Interval::Add(Start(unit, shifted), offset));
  }

  template<typename T>
  static std::optional<T> WithOrigin(const interval_t& width, T ts, T origin) {
    if (!Value::IsFinite(origin)) {
      return std::nullopt;
    }
    auto unit = UnitOf<T>(width);
    if (Value::IsFinite(ts)) {
      SetOrigin(unit, origin);
    }
    return Start(unit, ts);
  }

  template<typename T, typename FALLBACK>
  static void Execute(DataChunk& args, Vector& result,
                      const std::optional<DateTruncUnit>& unit,
                      FALLBACK&& fallback) {
    UnaryExecutor::Execute<T, T>(
      args.data[1], result, args.size(),
      absl::Overload{
        [&](T ts) { return unit ? Start(*unit, ts) : fallback(ts); },
        BucketStartBatch(unit),
      });
  }
};

template<typename T>
void TimeBucketFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  D_ASSERT(args.ColumnCount() == 2);
  const auto start = [](interval_t width, T ts) {
    return TimeBucket::Start(TimeBucket::UnitOf<T>(width), ts);
  };
  interval_t width;
  if (!ICUConstantArgs::TryGet(args.data[0], width)) {
    BinaryExecutor::Execute<interval_t, T, T>(args.data[0], args.data[1],
                                              result, start);
    return;
  }
  TimeBucket::Execute<T>(args, result, TimeBucket::TryUnit<T>(width),
                         [&](T ts) { return start(width, ts); });
}

template<typename T>
void TimeBucketOffsetFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  D_ASSERT(args.ColumnCount() == 3);
  interval_t width;
  interval_t offset;
  if (!ICUConstantArgs::TryGet(args.data[0], width) ||
      !ICUConstantArgs::TryGet(args.data[2], offset)) {
    TernaryExecutor::Execute<interval_t, T, interval_t, T>(
      args.data[0], args.data[1], args.data[2], result,
      [](interval_t width, T ts, interval_t offset) {
        return TimeBucket::WithOffset(width, ts, offset);
      });
    return;
  }
  auto unit = TimeBucket::TryUnit<T>(width);
  if (unit && DateTrunc::TryShift(*unit, offset)) {
    unit->anchor = DateTrunc::FloorMod(unit->anchor, unit->width);
  } else {
    unit.reset();
  }
  TimeBucket::Execute<T>(args, result, unit, [&](T ts) {
    return TimeBucket::WithOffset(width, ts, offset);
  });
}

template<typename T>
void TimeBucketOriginFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  D_ASSERT(args.ColumnCount() == 3);
  interval_t width;
  T origin;
  if (!ICUConstantArgs::TryGet(args.data[0], width) ||
      !ICUConstantArgs::TryGet(args.data[2], origin)) {
    TernaryExecutor::Execute<interval_t, T, T, T>(
      args.data[0], args.data[1], args.data[2], result,
      [](interval_t width, T ts, T origin) {
        return TimeBucket::WithOrigin(width, ts, origin);
      });
    return;
  }
  if (!Value::IsFinite(origin)) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }
  auto unit = TimeBucket::TryUnit<T>(width);
  if (unit &&
      (unit->unit == TimeBucket::Unit::MONTHS || FitsBucketTimestamp(origin))) {
    TimeBucket::SetOrigin(*unit, origin);
  } else {
    unit.reset();
  }
  TimeBucket::Execute<T>(args, result, unit, [&](T ts) {
    return *TimeBucket::WithOrigin(width, ts, origin);
  });
}

std::unique_ptr<FunctionData> BindTimeBucketOffset(
  BindScalarFunctionInput& input) {
  CheckOrderUnderShift(input, 2, DayLength::Fixed);
  return nullptr;
}

}  // namespace

template<typename T>
static std::array<ScalarFunction, 3> TimeBucketOverloads(
  const LogicalType& type) {
  const auto make = [&](scalar_function_t function) {
    ScalarFunction result({}, type, std::move(function));
    result.GetSignature()
      .AddParameter("bucket_width", LogicalType::INTERVAL)
      .AddParameter("timestamp", type);
    return result;
  };
  std::array result{
    make(TimeBucketFunction<T>),
    make(TimeBucketOffsetFunction<T>),
    make(TimeBucketOriginFunction<T>),
  };
  result[1].GetSignature().AddParameter("offset", LogicalType::INTERVAL);
  result[2].GetSignature().AddParameter("origin", type);
  return result;
}

ScalarFunctionSet TimeBucketFun::GetFunctions() {
  ScalarFunctionSet time_bucket;
  const auto add = [&]<typename T>(std::type_identity<T>,
                                   const LogicalType& type,
                                   bucket_rewrite_t rewrite) {
    auto overloads = TimeBucketOverloads<T>(type);
    overloads[1].SetBindCallback(BindTimeBucketOffset);
    for (auto& function : overloads) {
      function.SetArgProperties(1, ArgProperties().NonDecreasing());
      function.SetBucketRewriteCallback(rewrite);
      time_bucket.AddFunction(function);
    }
  };
  add(std::type_identity<date_t>{}, LogicalType::DATE, TimeBucketBucketRewrite);
  add(std::type_identity<timestamp_t>{}, LogicalType::TIMESTAMP,
      TimeBucketBucketRewrite);

  // Not monotonic (wraps)
  auto times_of_day = TimeBucketOverloads<dtime_t>(LogicalType::TIME);
  times_of_day[0].SetBucketRewriteCallback(TimeBucketBucketRewrite);
  for (auto& function : times_of_day) {
    time_bucket.AddFunction(function);
  }

  add(std::type_identity<timestamp_tz_t>{}, LogicalType::TIMESTAMP_TZ,
      ICUTimeBucketBucketRewrite);

  time_bucket.SetFallible();

  return time_bucket;
}

}  // namespace duckdb
