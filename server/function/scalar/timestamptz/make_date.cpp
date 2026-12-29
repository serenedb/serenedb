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

#include <cmath>

#include "iresearch/types/date.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/variadic.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/timestamptz/bucket.hpp"
#include "server/function/scalar/timestamptz/casts.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/date_trunc.hpp"
#include "server/function/scalar/timestamptz/zone_casts.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

date_t ICUMakeDate::Operation(Calendar* calendar, timestamp_tz_t instant) {
  if (!instant.IsFinite()) {
    return Timestamp::GetDate(timestamp_t(instant));
  }

  // Extract the time zone parts
  SetTime(calendar, instant);
  const auto era = ExtractField(calendar, CAL_ERA);
  const auto year = ExtractField(calendar, CAL_YEAR);
  const auto mm = ExtractField(calendar, CAL_MONTH) + 1;
  const auto dd = ExtractField(calendar, CAL_DATE);

  const auto yyyy = era ? year : (-year + 1);
  date_t result;
  if (!Date::TryFromDate(yyyy, mm, dd, result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("Unable to convert TIMESTAMPTZ to DATE"));
  }

  return result;
}

date_t ICUMakeDate::ToDate(ClientContext& context, timestamp_tz_t instant) {
  return Operation(BindData::Gregorian(context)->calendar.get(), instant);
}

bool ICUMakeDate::CastToDate(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
  auto& cast_data = downCast<CastData>(*parameters.cast_data);
  auto& info = downCast<BindData>(*cast_data.info);
  CalendarPtr calendar;
  auto row = [&](timestamp_tz_t input) {
    if (!calendar) {
      calendar = info.calendar->Copy();
    }
    return Operation(calendar.get(), input);
  };
  if (ICUZoneCasts::TryCast<timestamp_tz_t, date_t>(info.lut.get(), source,
                                                    result, count, row)) {
    return true;
  }
  UnaryExecutor::Execute<timestamp_tz_t, date_t>(source, result, count, row);
  return true;
}

bool ICUMakeDate::CastNsToDate(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
  auto& cast_data = downCast<CastData>(*parameters.cast_data);
  auto& info = downCast<BindData>(*cast_data.info);
  CalendarPtr calendar(info.calendar->Copy());

  UnaryExecutor::Execute<timestamp_tz_ns_t, date_t>(
    source, result, count, [&](timestamp_tz_ns_t input) {
      if (!input.IsFinite()) {
        return Timestamp::GetDate(timestamp_t(input.value));
      }
      // the date only needs the microsecond instant: floor the nanoseconds so
      // no instant moves past midnight
      const auto nanos = input.value;
      const auto micros = nanos / Interval::NANOS_PER_MICRO -
                          (nanos % Interval::NANOS_PER_MICRO < 0);
      return Operation(calendar.get(), timestamp_tz_t(micros));
    });
  return true;
}

static std::unique_ptr<ICUDateFunc::CastData> BindCastToDateData(
  BindCastInput& input) {
  if (!input.context) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Missing context for TIMESTAMPTZ to DATE cast."));
  }
  if (Settings::Get<DisableTimestamptzCastsSetting>(*input.context)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG(
        "Casting from TIMESTAMP WITH TIME ZONE to DATE without an explicit "
        "time zone has been disabled  - use \"AT TIME ZONE ...\""));
  }
  return std::make_unique<ICUDateFunc::CastData>(
    ICUDateFunc::BindData::Gregorian(*input.context));
}

BoundCastInfo ICUMakeDate::BindCastToDate(BindCastInput& input,
                                          const LogicalType& source,
                                          const LogicalType& target) {
  return BoundCastInfo(CastToDate, BindCastToDateData(input));
}

BoundCastInfo ICUMakeDate::BindCastNsToDate(BindCastInput& input,
                                            const LogicalType& source,
                                            const LogicalType& target) {
  return BoundCastInfo(CastNsToDate, BindCastToDateData(input));
}

void ICUMakeDate::AddCasts(BuiltinFunctions& loader) {
  loader.AddCastFunction(LogicalType::TIMESTAMP_TZ, LogicalType::DATE,
                         BindCastToDate);
  loader.AddCastFunction(LogicalType::TIMESTAMP_TZ_NS, LogicalType::DATE,
                         BindCastNsToDate);
}

struct ICUMakeTimestampTZFunc : public ICUDateFunc {
  template<typename T>
  static inline timestamp_tz_t Operation(Calendar* calendar, T yyyy, T mm, T dd,
                                         T hr, T mn, double ss) {
    const auto year =
      Date::ToAstronomicalYear(Cast::Operation<T, int32_t>(yyyy));
    const auto month = Cast::Operation<T, int32_t>(
      SubtractOperatorOverflowCheck::Operation<T, T, T>(mm, 1));
    const auto day = Cast::Operation<T, int32_t>(dd);
    const auto hour = Cast::Operation<T, int32_t>(hr);
    const auto min = Cast::Operation<T, int32_t>(mn);

    const auto secs = Cast::Operation<double, int32_t>(ss);
    ss -= secs;
    ss *= Interval::MSECS_PER_SEC;
    const auto millis = int32_t(ss);
    int64_t micros = LossyNumericCast<int64_t, double>(
      std::round((ss - millis) * Interval::MICROS_PER_MSEC));

    calendar->Set(CAL_YEAR, year);
    calendar->Set(CAL_MONTH, month);
    calendar->Set(CAL_DATE, day);
    calendar->Set(CAL_HOUR_OF_DAY, hour);
    calendar->Set(CAL_MINUTE, min);
    calendar->Set(CAL_SECOND, secs);
    calendar->Set(CAL_MILLISECOND, millis);

    return GetTime(calendar, micros);
  }

  template<typename T>
  static void FromMicros(DataChunk& input, ExpressionState& state,
                         Vector& result) {
    UnaryExecutor::Execute<T, timestamp_t>(
      input.data[0], result, [&](T micros) {
        const auto result = timestamp_t(micros);
        if (!result.IsFinite()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
            ERR_MSG("Timestamp microseconds out of range: ", micros));
        }
        return result;
      });
  }

  template<typename T>
  static void Execute(DataChunk& input, ExpressionState& state,
                      Vector& result) {
    auto& cache = downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));

    // Three cases: no TZ, constant TZ, variable TZ
    if (input.ColumnCount() == 6) {
      auto calendar = cache.GetBaseCalendar();
      VariadicExecutor::Execute<timestamp_tz_t, T, T, T, T, T, double>(
        input, result, [&](T yyyy, T mm, T dd, T hr, T mn, double ss) {
          return Operation<T>(calendar, yyyy, mm, dd, hr, mn, ss);
        });
    } else {
      D_ASSERT(input.ColumnCount() == 7);
      auto& tz_vec = input.data.back();
      if (tz_vec.GetVectorType() == VectorType::CONSTANT_VECTOR) {
        if (ConstantVector::IsNull(tz_vec)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("ICUMakeTimestamp called with constant NULL tz"));
        }
        auto calendar =
          cache.GetCalendar(*ConstantVector::GetData<string_t>(tz_vec));
        VariadicExecutor::Execute<timestamp_tz_t, T, T, T, T, T, double>(
          input, result, [&](T yyyy, T mm, T dd, T hr, T mn, double ss) {
            return Operation<T>(calendar, yyyy, mm, dd, hr, mn, ss);
          });
      } else {
        VariadicExecutor::Execute<timestamp_tz_t, T, T, T, T, T, double,
                                  string_t>(
          input, result,
          [&](T yyyy, T mm, T dd, T hr, T mn, double ss, string_t tz_id) {
            return Operation<T>(cache.GetCalendar(tz_id), yyyy, mm, dd, hr, mn,
                                ss);
          });
      }
    }
  }

  template<typename TA>
  static ScalarFunction GetSenaryFunction(const LogicalTypeId& type) {
    ScalarFunction function({}, LogicalType::TIMESTAMP_TZ, Execute<TA>, Bind);
    function.GetSignature()
      .AddParameter("year", type)
      .AddParameter("month", type)
      .AddParameter("day", type)
      .AddParameter("hour", type)
      .AddParameter("minute", type)
      .AddParameter("seconds", LogicalType::DOUBLE);
    function.SetFallible();
    function.SetInitStateCallback(InitCalendarCache);
    return function;
  }

  template<typename TA>
  static ScalarFunction GetSeptenaryFunction(const LogicalTypeId& type) {
    ScalarFunction function({}, LogicalType::TIMESTAMP_TZ, Execute<TA>, Bind);
    function.GetSignature()
      .AddParameter("year", type)
      .AddParameter("month", type)
      .AddParameter("day", type)
      .AddParameter("hour", type)
      .AddParameter("minute", type)
      .AddParameter("seconds", LogicalType::DOUBLE)
      .AddParameter("timezone", LogicalType::VARCHAR);
    function.SetFallible();
    function.SetInitStateCallback(InitCalendarCache);
    return function;
  }

  static void AddFunction(const Identifier& name, BuiltinFunctions& loader) {
    ScalarFunctionSet set{name};
    set.AddFunction(GetSenaryFunction<int64_t>(LogicalType::BIGINT));
    set.AddFunction(GetSeptenaryFunction<int64_t>(LogicalType::BIGINT));
    ScalarFunction function({}, LogicalType::TIMESTAMP_TZ, FromMicros<int64_t>);
    function.GetSignature().AddParameter("micros", LogicalType::BIGINT);
    function.SetFallible();
    set.AddFunction(function);
    loader.AddFunction(set);
  }
};

void RegisterICUMakeDateFunctions(BuiltinFunctions& loader) {
  ICUMakeTimestampTZFunc::AddFunction("make_timestamptz", loader);
  ICUMakeDate::AddCasts(loader);
}

}  // namespace duckdb
