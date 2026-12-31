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

#include <absl/strings/str_cat.h>

#include <cmath>
#include <string>
#include <string_view>

#include "iresearch/types/date.hpp"
#include "iresearch/types/logical_type_axis.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/variadic.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/timestamptz/bucket.hpp"
#include "server/function/scalar/timestamptz/casts.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/date_trunc.hpp"
#include "server/function/scalar/timestamptz/zone_casts.hpp"
#include "server/planner/expression/constant.hpp"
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Unable to convert TIMESTAMPTZ to DATE"));
  }

  return result;
}

template<typename SOURCE>
bool ICUMakeDate::CastToDate(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
  CalendarRows rows(parameters);
  ICUZoneCasts::Execute<SOURCE, date_t>(
    rows.GetTable(), source, result, count, [&](SOURCE input) {
      if (!input.IsFinite()) {
        return Timestamp::GetDate(timestamp_t(input.value));
      }
      return Operation(rows.GetCalendar(), DateTrunc::ToMicros(input));
    });
  return true;
}

template bool ICUMakeDate::CastToDate<timestamp_tz_t>(Vector&, Vector&, idx_t,
                                                      CastParameters&);

BoundCastInfo ICUMakeDate::BindCastToDate(BindCastInput& input,
                                          const LogicalType& source,
                                          const LogicalType& target) {
  auto cast_data = BindImplicitZone(input, "TIMESTAMP WITH TIME ZONE", "DATE");
  return irs::Resolve<LogicalInstantTypes>(source.id(), [&]<typename SOURCE> {
    return BoundCastInfo(CastToDate<SOURCE>, std::move(cast_data));
  });
}

void ICUMakeDate::AddCasts(BuiltinFunctions& loader) {
  loader.AddCastFunction(LogicalType::TIMESTAMP_TZ, LogicalType::DATE,
                         BindCastToDate);
  loader.AddCastFunction(LogicalType::TIMESTAMP_TZ_NS, LogicalType::DATE,
                         BindCastToDate);
}

struct ICUMakeTimestampTZFunc : public ICUDateFunc {
  // A numeric zone counts east here, as in ISO 8601. In the name of a zone it
  // counts west, as in POSIX.
  static std::string NameOfZone(string_t zone) {
    const auto name = zone.AsView();
    const bool is_east = name.starts_with('+');
    if ((is_east || name.starts_with('-')) && TimeZone::FixedOffset(name)) {
      return absl::StrCat(is_east ? "-" : "+", name.substr(1));
    }
    return std::string{name};
  }

  static ScalarFunction GetNameOfZoneFunction() {
    return ScalarFunction(
      Identifier("__internal_icu_name_of_zone"), {LogicalType::VARCHAR},
      LogicalType::VARCHAR,
      [](DataChunk& input, ExpressionState&, Vector& result) {
        UnaryExecutor::Execute<string_t, string_t>(
          input.data[0], result, [&](string_t zone) {
            return StringVector::AddString(result, NameOfZone(zone));
          });
      });
  }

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
            ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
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
        auto calendar = cache.GetCalendar(
          NameOfZone(*ConstantVector::GetData<string_t>(tz_vec)));
        VariadicExecutor::Execute<timestamp_tz_t, T, T, T, T, T, double>(
          input, result, [&](T yyyy, T mm, T dd, T hr, T mn, double ss) {
            return Operation<T>(calendar, yyyy, mm, dd, hr, mn, ss);
          });
      } else {
        VariadicExecutor::Execute<timestamp_tz_t, T, T, T, T, T, double,
                                  string_t>(
          input, result,
          [&](T yyyy, T mm, T dd, T hr, T mn, double ss, string_t tz_id) {
            return Operation<T>(cache.GetCalendar(NameOfZone(tz_id)), yyyy, mm,
                                dd, hr, mn, ss);
          });
      }
    }
  }

  static std::unique_ptr<Expression> BindGregorianFields(
    FunctionBindExpressionInput& input) {
    const auto& info = downCast<BindData>(*input.bind_data);
    if (!info.IsGregorian()) {
      return nullptr;
    }
    auto fields = std::move(input.children);
    std::vector<std::unique_ptr<Expression>> local(2);
    FunctionBinder binder(input.context);
    if (fields.size() == 7) {
      std::vector<std::unique_ptr<Expression>> zone;
      zone.push_back(std::move(fields.back()));
      local[0] =
        binder.BindScalarFunction(GetNameOfZoneFunction(), std::move(zone));
      fields.pop_back();
    } else {
      local[0] =
        std::make_unique<BoundConstantExpression>(Value(info.tz_setting));
    }
    local[1] = binder.BindScalarFunction("make_timestamp", std::move(fields));
    return binder.BindScalarFunction("timezone", std::move(local));
  }

  static ScalarFunction GetFieldsFunction(bool with_zone) {
    ScalarFunction function({}, LogicalType::TIMESTAMP_TZ, Execute<int64_t>,
                            Bind);
    auto& signature = function.GetSignature();
    for (const auto* field : {"year", "month", "day", "hour", "minute"}) {
      signature.AddParameter(field, LogicalType::BIGINT);
    }
    signature.AddParameter("seconds", LogicalType::DOUBLE);
    if (with_zone) {
      signature.AddParameter("timezone", LogicalType::VARCHAR);
    }
    function.SetFallible();
    function.SetInitStateCallback(InitCalendarCache);
    function.SetBindExpressionCallback(BindGregorianFields);
    return function;
  }

  static void AddFunction(const Identifier& name, BuiltinFunctions& loader) {
    ScalarFunctionSet set{name};
    set.AddFunction(GetFieldsFunction(false));
    set.AddFunction(GetFieldsFunction(true));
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
