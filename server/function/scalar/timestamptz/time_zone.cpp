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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/rules.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/coarsen_timestamp.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/transaction.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/timestamptz/casts.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/time_zone_stats.hpp"
#include "server/function/scalar/timestamptz/zone_casts.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

struct ICUTimeZoneData : public GlobalTableFunctionState {
  ICUTimeZoneData() : now(Calendar::GetNow()) {}

  idx_t offset = 0;
  int64_t now;
};

static std::unique_ptr<FunctionData> ICUTimeZoneBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  names.emplace_back("name");
  return_types.emplace_back(LogicalType::VARCHAR);
  names.emplace_back("abbrev");
  return_types.emplace_back(LogicalType::VARCHAR);
  names.emplace_back("utc_offset");
  return_types.emplace_back(LogicalType::INTERVAL);
  names.emplace_back("is_dst");
  return_types.emplace_back(LogicalType::BOOLEAN);

  return nullptr;
}

static std::unique_ptr<GlobalTableFunctionState> ICUTimeZoneInit(
  ClientContext& context, TableFunctionInitInput& input) {
  return std::make_unique<ICUTimeZoneData>();
}

static void ICUTimeZoneFunction(ClientContext& context,
                                TableFunctionInput& data_p, DataChunk& output) {
  auto& data = downCast<ICUTimeZoneData>(*data_p.global_state);
  const auto& names = TimeZone::GetAvailableIds();
  idx_t index = 0;

  // name, VARCHAR
  auto& name_col = output.data[0];
  // abbrev, VARCHAR
  auto& abbrev = output.data[1];
  // utc_offset, INTERVAL
  auto& utc_offset = output.data[2];
  // is_dst, BOOLEAN
  auto& is_dst = output.data[3];

  while (index < STANDARD_VECTOR_SIZE && data.offset < names.size()) {
    // The LONG name is the one we looked up
    const auto& long_id = names[data.offset++];

    // We don't have the zone tree for determining abbreviated names,
    // so the SHORT name is the shortest, lexicographically first equivalent TZ
    // without a slash.
    auto short_id = long_id;
    for (const auto& eid : TimeZone::GetEquivalentIds(long_id)) {
      if (eid.find('/') != std::string::npos) {
        continue;
      }
      if (eid.size() < short_id.size() ||
          (eid.size() == short_id.size() && eid < short_id)) {
        short_id = eid;
      }
    }

    auto tz = TimeZone::TryCreate(long_id);
    int32_t raw_offset_ms;
    int32_t dst_offset_ms;
    tz->GetOffset(data.now, raw_offset_ms, dst_offset_ms);

    name_col.Append(Value(long_id));
    abbrev.Append(Value(short_id));
    // What PG reports is the total offset for today,
    // which is the total offset (i.e., "raw") plus the DST offset.
    raw_offset_ms += dst_offset_ms;
    utc_offset.Append(Value::INTERVAL(
      Interval::FromMicro(raw_offset_ms * Interval::MICROS_PER_MSEC)));
    is_dst.Append(Value::BOOLEAN(dst_offset_ms != 0));
    ++index;
  }
}

struct ICUFromNaiveTimestamp : public ICUDateFunc {
  //! Non-throwing form, so a TRY_CAST can turn the failure into NULL rather
  //! than an error.
  static bool TryOperation(Calendar* calendar, timestamp_t naive,
                           timestamp_tz_t& result, std::string& error) {
    if (!naive.IsFinite()) {
      result = timestamp_tz_t(naive);
      return true;
    }
    SetTimeParts(calendar, naive);
    if (!TryGetTime(calendar, GetMicrosPart(naive), result)) {
      error = "ICU date overflows timestamp range";
      return false;
    }
    return true;
  }

  static bool TryOperation(Calendar* calendar, timestamp_ns_t naive,
                           timestamp_tz_ns_t& result, std::string& error) {
    if (!naive.IsFinite()) {
      result = timestamp_tz_ns_t(naive);
      return true;
    }

    auto nanos =
      UnsafeNumericCast<int32_t>(naive.value % Interval::NANOS_PER_MICRO);
    timestamp_t micros(naive.value / Interval::NANOS_PER_MICRO);
    timestamp_tz_t cast;
    if (!TryOperation(calendar, micros, cast, error)) {
      return false;
    }

    timestamp_ns_t scaled;
    if (!Timestamp::TryFromTimestampNanos(timestamp_t(cast), nanos, scaled)) {
      error = "ICU date overflows timestamp_ns range";
      return false;
    }
    result = timestamp_tz_ns_t(scaled);
    return true;
  }

  //! Shared by both forms: push the naive parts into the calendar, and recover
  //! the sub-millisecond remainder.
  static void SetTimeParts(Calendar* calendar, timestamp_t naive) {
    date_t local_date;
    dtime_t local_time;
    Timestamp::Convert(naive, local_date, local_time);

    int32_t year, mm, dd;
    Date::Convert(local_date, year, mm, dd);

    int32_t hr, mn, secs, frac;
    Time::Convert(local_time, hr, mn, secs, frac);
    const int32_t millis = frac / int32_t(Interval::MICROS_PER_MSEC);

    calendar->Set(CAL_YEAR, year);
    calendar->Set(CAL_MONTH, int32_t(mm - 1));
    calendar->Set(CAL_DATE, dd);
    calendar->Set(CAL_HOUR_OF_DAY, hr);
    calendar->Set(CAL_MINUTE, mn);
    calendar->Set(CAL_SECOND, secs);
    calendar->Set(CAL_MILLISECOND, millis);
  }

  static uint64_t GetMicrosPart(timestamp_t naive) {
    date_t local_date;
    dtime_t local_time;
    Timestamp::Convert(naive, local_date, local_time);
    int32_t hr, mn, secs, frac;
    Time::Convert(local_time, hr, mn, secs, frac);
    return uint64_t(frac % Interval::MICROS_PER_MSEC);
  }

  static inline timestamp_tz_t Operation(Calendar* calendar,
                                         timestamp_t naive) {
    if (!naive.IsFinite()) {
      return timestamp_tz_t(naive);
    }

    // Extract the parts from the "instant"
    date_t local_date;
    dtime_t local_time;
    Timestamp::Convert(naive, local_date, local_time);

    int32_t year;
    int32_t mm;
    int32_t dd;
    Date::Convert(local_date, year, mm, dd);

    int32_t hr;
    int32_t mn;
    int32_t secs;
    int32_t frac;
    Time::Convert(local_time, hr, mn, secs, frac);
    int32_t millis = frac / int32_t(Interval::MICROS_PER_MSEC);
    uint64_t micros = frac % Interval::MICROS_PER_MSEC;

    // Use them to set the time in the time zone
    calendar->Set(CAL_YEAR, year);
    calendar->Set(CAL_MONTH, int32_t(mm - 1));
    calendar->Set(CAL_DATE, dd);
    calendar->Set(CAL_HOUR_OF_DAY, hr);
    calendar->Set(CAL_MINUTE, mn);
    calendar->Set(CAL_SECOND, secs);
    calendar->Set(CAL_MILLISECOND, millis);

    return GetTime(calendar, micros);
  }

  static inline timestamp_tz_ns_t Operation(Calendar* calendar,
                                            timestamp_ns_t naive) {
    if (!naive.IsFinite()) {
      return timestamp_tz_ns_t(naive);
    }

    auto nanos =
      UnsafeNumericCast<int32_t>(naive.value % Interval::NANOS_PER_MICRO);
    timestamp_t micros(naive.value / Interval::NANOS_PER_MICRO);
    timestamp_t cast(Operation(calendar, micros));

    timestamp_ns_t result;
    if (!Timestamp::TryFromTimestampNanos(cast, nanos, result)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                      ERR_MSG("ICU date overflows timestamp_ns range"));
    }
    return timestamp_tz_ns_t(result);
  }

  template<typename SRC, typename DST>
  static bool CastFromNaive(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
    auto& cast_data = downCast<CastData>(*parameters.cast_data);
    auto& info = downCast<BindData>(*cast_data.info);
    CalendarPtr calendar;

    bool all_converted = true;
    UnaryExecutor::Execute<SRC, DST>(
      source, result, count, [&](SRC input) -> std::optional<DST> {
        using NAIVE = timestamp_base_t<DST::PRECISION, false>;
        NAIVE naive;
        if (!TryCast::Operation(input, naive)) {
          if constexpr (std::is_same_v<SRC, date_t>) {
            HandleCastError::AssignError(CastExceptionText<SRC, NAIVE>(input),
                                         parameters,
                                         ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
          } else {
            HandleCastError::AssignError(
              "Could not convert Timestamp to higher precision.", parameters,
              ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
          }
          all_converted = false;
          return std::nullopt;
        }
        DST shifted;
        if (info.lut && ICUZoneCasts::Try(*info.lut, naive, shifted)) {
          return shifted;
        }
        if (!calendar) {
          calendar = info.calendar->Copy();
        }
        // the zone shift can overflow, and a TRY_CAST must see that as NULL
        // rather than an exception
        std::string error;
        if (!TryOperation(calendar.get(), naive, shifted, error)) {
          HandleCastError::AssignError(error, parameters,
                                       ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
          all_converted = false;
          return std::nullopt;
        }
        return shifted;
      });
    return all_converted;
  }

  template<typename SRC>
  static BoundCastInfo BindCastFromNaiveType(BindCastInput& input,
                                             const LogicalType& target) {
    auto cast_data =
      std::make_unique<CastData>(BindData::Gregorian(*input.context));
    switch (target.id()) {
      case LogicalTypeId::TIMESTAMP_TZ:
        return BoundCastInfo(CastFromNaive<SRC, timestamp_tz_t>,
                             std::move(cast_data));
      case LogicalTypeId::TIMESTAMP_TZ_NS:
        return BoundCastInfo(CastFromNaive<SRC, timestamp_tz_ns_t>,
                             std::move(cast_data));
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Type ", magic_enum::enum_name(target.id()),
                                " not handled in BindCastFromNaiveType"));
    }
  }

  static BoundCastInfo BindCastFromNaive(BindCastInput& input,
                                         const LogicalType& source,
                                         const LogicalType& target) {
    if (!input.context) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Missing context for TIMESTAMP to TIMESTAMPTZ cast."));
    }
    if (Settings::Get<DisableTimestamptzCastsSetting>(*input.context)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG(
          "Casting from TIMESTAMP to TIMESTAMP WITH TIME ZONE without an "
          "explicit time zone has been disabled  - use \"AT TIME ZONE ...\""));
    }

    switch (source.id()) {
      case LogicalTypeId::TIMESTAMP:
        return BindCastFromNaiveType<timestamp_t>(input, target);
      case LogicalTypeId::TIMESTAMP_MS:
        return BindCastFromNaiveType<timestamp_ms_t>(input, target);
      case LogicalTypeId::TIMESTAMP_NS:
        return BindCastFromNaiveType<timestamp_ns_t>(input, target);
      case LogicalTypeId::TIMESTAMP_SEC:
        return BindCastFromNaiveType<timestamp_sec_t>(input, target);
      case LogicalTypeId::DATE:
        return BindCastFromNaiveType<date_t>(input, target);
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Type ", magic_enum::enum_name(source.id()),
                                " not handled in BindCastFromNaive"));
    }
  }
  static void AddCast(CastFunctionSet& casts, const LogicalType& source,
                      const LogicalType& target) {
    const auto implicit_cost = CastRules::ImplicitCast(source, target);
    casts.RegisterCastFunction(source, target, BindCastFromNaive,
                               implicit_cost);
  }

  static void AddCasts(BuiltinFunctions& loader) {
    auto& casts = CastFunctionSet::Get();

    AddCast(casts, LogicalType::TIMESTAMP, LogicalType::TIMESTAMP_TZ);
    AddCast(casts, LogicalType::TIMESTAMP_MS, LogicalType::TIMESTAMP_TZ);
    AddCast(casts, LogicalType::TIMESTAMP_NS, LogicalType::TIMESTAMP_TZ);
    AddCast(casts, LogicalType::TIMESTAMP_NS, LogicalType::TIMESTAMP_TZ_NS);
    AddCast(casts, LogicalType::TIMESTAMP_S, LogicalType::TIMESTAMP_TZ);
    AddCast(casts, LogicalType::DATE, LogicalType::TIMESTAMP_TZ);

    AddCast(casts, LogicalType::TIMESTAMP, LogicalType::TIMESTAMP_TZ_NS);
    AddCast(casts, LogicalType::TIMESTAMP_MS, LogicalType::TIMESTAMP_TZ_NS);
    AddCast(casts, LogicalType::TIMESTAMP_S, LogicalType::TIMESTAMP_TZ_NS);
    AddCast(casts, LogicalType::DATE, LogicalType::TIMESTAMP_TZ_NS);
  }
};

struct ICUToNaiveTimestamp : public ICUDateFunc {
  //! Non-throwing form, so a TRY_CAST can turn the failure into NULL rather
  //! than an error. The error text is returned for the throwing form and for
  //! CastParameters, keeping both spellings identical.
  static bool TryOperation(Calendar* calendar, timestamp_tz_t instant,
                           timestamp_t& naive, std::string& error) {
    if (!instant.IsFinite()) {
      naive = timestamp_t(instant);
      return true;
    }

    // Extract the time zone parts
    auto micros = int32_t(SetTime(calendar, instant));
    const auto era = ExtractField(calendar, CAL_ERA);
    const auto year = ExtractField(calendar, CAL_YEAR);
    const auto mm = ExtractField(calendar, CAL_MONTH) + 1;
    const auto dd = ExtractField(calendar, CAL_DATE);

    const auto yyyy = era ? year : (-year + 1);
    date_t local_date;
    if (!Date::TryFromDate(yyyy, mm, dd, local_date)) {
      error = "Unable to convert TIMESTAMPTZ to local date";
      return false;
    }

    const auto hr = ExtractField(calendar, CAL_HOUR_OF_DAY);
    const auto mn = ExtractField(calendar, CAL_MINUTE);
    const auto secs = ExtractField(calendar, CAL_SECOND);
    const auto millis = ExtractField(calendar, CAL_MILLISECOND);

    micros += millis * int32_t(Interval::MICROS_PER_MSEC);
    dtime_t local_time = Time::FromTime(hr, mn, secs, micros);

    if (!Timestamp::TryFromDatetime(local_date, local_time, naive)) {
      error = "Unable to convert TIMESTAMPTZ to local TIMESTAMP";
      return false;
    }

    return true;
  }

  static inline timestamp_t Operation(Calendar* calendar,
                                      timestamp_tz_t instant) {
    timestamp_t naive;
    std::string error;
    if (!TryOperation(calendar, instant, naive, error)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                      ERR_MSG(error));
    }
    return naive;
  }

  static bool TryOperation(Calendar* calendar, timestamp_tz_ns_t instant,
                           timestamp_ns_t& result, std::string& error) {
    if (!instant.IsFinite()) {
      result = timestamp_ns_t(instant);
      return true;
    }

    auto nanos =
      UnsafeNumericCast<int32_t>(instant.value % Interval::NANOS_PER_MICRO);
    timestamp_tz_t micros(instant.value / Interval::NANOS_PER_MICRO);
    timestamp_t cast;
    if (!TryOperation(calendar, micros, cast, error)) {
      return false;
    }

    if (!Timestamp::TryFromTimestampNanos(cast, nanos, result)) {
      error = "ICU date overflows timestamp_ns range";
      return false;
    }
    return true;
  }

  static inline timestamp_ns_t Operation(Calendar* calendar,
                                         timestamp_tz_ns_t instant) {
    timestamp_ns_t result;
    std::string error;
    if (!TryOperation(calendar, instant, result, error)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                      ERR_MSG(error));
    }
    return result;
  }

  template<typename SRC, typename DST>
  static bool CastToNaive(Vector& source, Vector& result, idx_t count,
                          CastParameters& parameters) {
    auto& cast_data = downCast<CastData>(*parameters.cast_data);
    auto& info = downCast<BindData>(*cast_data.info);
    CalendarPtr calendar;

    bool all_converted = true;
    UnaryExecutor::Execute<SRC, DST>(
      source, result, count, [&](SRC input) -> std::optional<DST> {
        using NAIVE = timestamp_base_t<SRC::PRECISION, false>;
        NAIVE naive;
        if (!info.lut || !ICUZoneCasts::Try(*info.lut, input, naive)) {
          if (!calendar) {
            calendar = info.calendar->Copy();
          }
          // the zone shift itself can fail, and a TRY_CAST must see that as
          // NULL rather than an exception
          std::string error;
          if (!TryOperation(calendar.get(), input, naive, error)) {
            HandleCastError::AssignError(error, parameters,
                                         ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
            all_converted = false;
            return std::nullopt;
          }
        }
        DST output;
        if (!TryCast::Operation(naive, output)) {
          if constexpr (ICUZoneCasts::IS_TIME<DST>) {
            if (!naive.IsFinite()) {
              return std::nullopt;
            }
          }
          if constexpr (DST::PRECISION < SRC::PRECISION) {
            HandleCastError::AssignError(CoarsenTimestamp::kOutOfRange,
                                         parameters,
                                         ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
          } else {
            HandleCastError::AssignError(
              "Could not convert Timestamp to higher precision.", parameters,
              ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
          }
          all_converted = false;
          return std::nullopt;
        }
        return output;
      });
    return all_converted;
  }

  template<typename SRC, typename DST>
  static bool CastToNaiveFixed(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
    auto& info =
      downCast<BindData>(*downCast<CastData>(*parameters.cast_data).info);
    ICUZoneCasts::FixedShiftCast<SRC, DST>(*info.lut, source, result, count);
    return true;
  }

  template<typename SRC, typename DST>
  static std::unique_ptr<BaseStatistics> CastToNaiveStatistics(
    CastStatisticsInput& input) {
    input.SetFunction(CastToNaive<SRC, DST>);
    auto& info =
      downCast<BindData>(*downCast<CastData>(*input.CastData()).info);
    if (!info.lut ||
        !ICUZoneCasts::FixedShiftFits<SRC, DST>(*info.lut, input.child_stats)) {
      return nullptr;
    }
    input.SetFunction(CastToNaiveFixed<SRC, DST>);
    return ICUZoneCasts::FixedShiftStatistics<SRC, DST>(
      *info.lut, input.child_stats, input.target_type);
  }

  template<typename SRC, typename DST>
  static BoundCastInfo NaiveCast(std::unique_ptr<BoundCastData> cast_data) {
    BoundCastInfo result(CastToNaive<SRC, DST>, std::move(cast_data));
    result.SetStatisticsCallback(CastToNaiveStatistics<SRC, DST>);
    return result;
  }

  static BoundCastInfo BindCastToNaive(BindCastInput& input,
                                       const LogicalType& source,
                                       const LogicalType& target) {
    if (!input.context) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Missing context for TIMESTAMPTZ to ",
                              magic_enum::enum_name(target.id()), " cast."));
    }
    if (Settings::Get<DisableTimestamptzCastsSetting>(*input.context)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("Casting from TIMESTAMP WITH TIME ZONE to ",
                              magic_enum::enum_name(target.id()),
                              " without an explicit time zone has been "
                              "disabled  - use \"AT TIME ZONE ...\""));
    }

    auto cast_data =
      std::make_unique<CastData>(BindData::Gregorian(*input.context));

    switch (source.id()) {
      case LogicalTypeId::TIMESTAMP_TZ:
        switch (target.id()) {
          case LogicalType::TIME:
            return NaiveCast<timestamp_tz_t, dtime_t>(std::move(cast_data));
          case LogicalType::TIME_NS:
            return NaiveCast<timestamp_tz_t, dtime_ns_t>(std::move(cast_data));
          case LogicalType::TIMESTAMP:
            return NaiveCast<timestamp_tz_t, timestamp_t>(std::move(cast_data));
          case LogicalType::TIMESTAMP_S:
            return NaiveCast<timestamp_tz_t, timestamp_sec_t>(
              std::move(cast_data));
          case LogicalType::TIMESTAMP_MS:
            return NaiveCast<timestamp_tz_t, timestamp_ms_t>(
              std::move(cast_data));
          case LogicalType::TIMESTAMP_NS:
            return NaiveCast<timestamp_tz_t, timestamp_ns_t>(
              std::move(cast_data));
          default:
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                            ERR_MSG("Type ", magic_enum::enum_name(target.id()),
                                    " not handled in BindCastToNaive"));
        }
      case LogicalTypeId::TIMESTAMP_TZ_NS:
        switch (target.id()) {
          case LogicalType::TIME:
            return NaiveCast<timestamp_tz_ns_t, dtime_t>(std::move(cast_data));
          case LogicalType::TIME_NS:
            return NaiveCast<timestamp_tz_ns_t, dtime_ns_t>(
              std::move(cast_data));
          case LogicalType::TIMESTAMP:
            return NaiveCast<timestamp_tz_ns_t, timestamp_t>(
              std::move(cast_data));
          case LogicalType::TIMESTAMP_S:
            return NaiveCast<timestamp_tz_ns_t, timestamp_sec_t>(
              std::move(cast_data));
          case LogicalType::TIMESTAMP_MS:
            return NaiveCast<timestamp_tz_ns_t, timestamp_ms_t>(
              std::move(cast_data));
          case LogicalType::TIMESTAMP_NS:
            return NaiveCast<timestamp_tz_ns_t, timestamp_ns_t>(
              std::move(cast_data));
          default:
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                            ERR_MSG("Type ", magic_enum::enum_name(target.id()),
                                    " not handled in BindCastToNaive"));
        }
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Type ", magic_enum::enum_name(source.id()),
                                " not handled in BindCastToNaive"));
    }
  }

  static void AddCast(CastFunctionSet& casts, const LogicalType& source,
                      const LogicalType& target) {
    const auto implicit_cost = CastRules::ImplicitCast(source, target);
    casts.RegisterCastFunction(source, target, BindCastToNaive, implicit_cost);
  }

  static void AddCasts(BuiltinFunctions& loader) {
    auto& casts = CastFunctionSet::Get();

    AddCast(casts, LogicalType::TIMESTAMP_TZ, LogicalType::TIMESTAMP);
    AddCast(casts, LogicalType::TIMESTAMP_TZ, LogicalType::TIMESTAMP_MS);
    AddCast(casts, LogicalType::TIMESTAMP_TZ, LogicalType::TIMESTAMP_NS);
    AddCast(casts, LogicalType::TIMESTAMP_TZ, LogicalType::TIMESTAMP_S);
    AddCast(casts, LogicalType::TIMESTAMP_TZ, LogicalType::TIME);
    AddCast(casts, LogicalType::TIMESTAMP_TZ, LogicalType::TIME_NS);

    AddCast(casts, LogicalType::TIMESTAMP_TZ_NS, LogicalType::TIMESTAMP_NS);
    AddCast(casts, LogicalType::TIMESTAMP_TZ_NS, LogicalType::TIME_NS);
    AddCast(casts, LogicalType::TIMESTAMP_TZ_NS, LogicalType::TIMESTAMP);
    AddCast(casts, LogicalType::TIMESTAMP_TZ_NS, LogicalType::TIMESTAMP_MS);
    AddCast(casts, LogicalType::TIMESTAMP_TZ_NS, LogicalType::TIMESTAMP_S);
    AddCast(casts, LogicalType::TIMESTAMP_TZ_NS, LogicalType::TIME);
  }
};

struct ICULocalTimestampFunc : public ICUDateFunc {
  static timestamp_t GetLocalTimestamp(ExpressionState& state) {
    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<BindData>(*func_expr.BindInfo());
    CalendarPtr calendar_ptr(info.calendar->Copy());
    return ICUToNaiveTimestamp::Operation(
      calendar_ptr.get(),
      sdb::ConnectionContext::Get(state.GetContext()).Transaction().Start());
  }

  static ScalarFunction WithinQuery(ScalarFunction function) {
    function.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
    return function;
  }

  static void Execute(DataChunk& input, ExpressionState& state,
                      Vector& result) {
    D_ASSERT(input.ColumnCount() == 0);
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    auto rdata = ConstantVector::GetData<timestamp_t>(result);
    rdata[0] = GetLocalTimestamp(state);
  }

  static void AddFunction(const Identifier& name, BuiltinFunctions& loader) {
    ScalarFunctionSet set{name};
    set.AddFunction(WithinQuery(
      ScalarFunction({}, LogicalType::TIMESTAMP, Execute, BindGregorian)));
    loader.AddFunction(set);
  }
};

struct ICULocalTimeFunc : public ICUDateFunc {
  static void Execute(DataChunk& input, ExpressionState& state,
                      Vector& result) {
    D_ASSERT(input.ColumnCount() == 0);
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    auto rdata = ConstantVector::GetData<dtime_t>(result);
    const auto local = ICULocalTimestampFunc::GetLocalTimestamp(state);
    rdata[0] = Timestamp::GetTime(local);
  }

  static void AddFunction(const Identifier& name, BuiltinFunctions& loader) {
    ScalarFunctionSet set{name};
    set.AddFunction(ICULocalTimestampFunc::WithinQuery(
      ScalarFunction({}, LogicalType::TIME, Execute, BindGregorian)));
    loader.AddFunction(set);
  }
};

dtime_tz_t ICUToTimeTZ::Operation(Calendar* calendar, dtime_tz_t timetz) {
  // Normalise to +00:00, add TZ offset, then set offset to TZ
  auto time = Time::NormalizeTimeTZ(timetz);

  auto offset = GetTimeTZOffset(calendar);

  date_t date(0);
  time = Interval::Add(time, {0, 0, offset * Interval::MICROS_PER_SEC}, date);
  return dtime_tz_t(time, offset);
}

bool ICUToTimeTZ::ToTimeTZ(Calendar* calendar, timestamp_tz_t instant,
                           dtime_tz_t& result,
                           optional_ptr<std::string> error_message) {
  if (!instant.IsFinite()) {
    return false;
  }

  // Time in current TZ
  auto micros = int32_t(SetTime(calendar, instant));
  const auto hour = ExtractField(calendar, CAL_HOUR_OF_DAY);
  const auto minute = ExtractField(calendar, CAL_MINUTE);
  const auto second = ExtractField(calendar, CAL_SECOND);
  const auto millis = ExtractField(calendar, CAL_MILLISECOND);
  micros += millis * int32_t(Interval::MICROS_PER_MSEC);
  if (!Time::IsValidTime(hour, minute, second, micros)) {
    return false;
  }
  const auto time = Time::FromTime(hour, minute, second, micros);

  // Offset in current TZ
  int32_t offset;
  if (!error_message) {
    offset = GetTimeTZOffset(calendar);
  } else if (!TryGetTimeTZOffset(calendar, offset)) {
    *error_message = TimeTZOffsetError(offset);
    return false;
  }

  result = dtime_tz_t(time, offset);
  return true;
}

bool ICUToTimeTZ::CastToTimeTZ(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
  auto& cast_data = downCast<CastData>(*parameters.cast_data);
  auto& info = downCast<BindData>(*cast_data.info);
  CalendarPtr calendar(info.calendar->Copy());

  bool all_converted = true;
  UnaryExecutor::Execute<timestamp_tz_t, dtime_tz_t>(
    source, result, count,
    [&](timestamp_tz_t input) -> std::optional<dtime_tz_t> {
      dtime_tz_t output;
      if (info.lut && ICUZoneCasts::Try(*info.lut, input, output)) {
        return output;
      }
      std::string error_message;
      if (ToTimeTZ(calendar.get(), input, output, error_message)) {
        return output;
      }
      if (!error_message.empty()) {
        HandleCastError::AssignError(
          error_message, parameters,
          ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE);
        all_converted = false;
      }
      return std::nullopt;
    });
  return all_converted;
}

bool ICUToTimeTZ::CastToTimeTZNs(Vector& source, Vector& result, idx_t count,
                                 CastParameters& parameters) {
  auto& cast_data = downCast<CastData>(*parameters.cast_data);
  auto& info = downCast<BindData>(*cast_data.info);
  CalendarPtr calendar(info.calendar->Copy());

  bool all_converted = true;
  UnaryExecutor::Execute<timestamp_tz_ns_t, dtime_tz_t>(
    source, result, count,
    [&](timestamp_tz_ns_t input) -> std::optional<dtime_tz_t> {
      if (!input.IsFinite()) {
        return std::nullopt;
      }
      const auto micros = Cast::Operation<timestamp_ns_t, timestamp_t>(
        timestamp_ns_t(input.value));
      dtime_tz_t output;
      if (info.lut &&
          ICUZoneCasts::Try(*info.lut, timestamp_tz_t(micros.value), output)) {
        return output;
      }
      std::string error_message;
      if (ToTimeTZ(calendar.get(), timestamp_tz_t(micros.value), output,
                   error_message)) {
        return output;
      }
      if (!error_message.empty()) {
        HandleCastError::AssignError(
          error_message, parameters,
          ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE);
        all_converted = false;
      }
      return std::nullopt;
    });
  return all_converted;
}

BoundCastInfo ICUToTimeTZ::BindCastToTimeTZ(BindCastInput& input,
                                            const LogicalType& source,
                                            const LogicalType& target) {
  if (!input.context) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Missing context for TIMESTAMPTZ to TIMETZ cast."));
  }

  auto cast_data =
    std::make_unique<CastData>(BindData::Gregorian(*input.context));

  if (source.id() == LogicalTypeId::TIMESTAMP_TZ_NS) {
    return BoundCastInfo(CastToTimeTZNs, std::move(cast_data));
  }
  return BoundCastInfo(CastToTimeTZ, std::move(cast_data));
}

template<typename SOURCE>
bool ICUToTimeTZ::CastFromTime(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
  auto& cast_data = downCast<CastData>(*parameters.cast_data);
  auto& info = downCast<BindData>(*cast_data.info);
  CalendarPtr calendar_ptr(info.calendar->Copy());
  auto calendar = calendar_ptr.get();

  // Read the session UTC offset (with DST) from the calendar.
  // This mirrors the no-offset branch in ICUStrptime::VarcharToTimeTZ so that
  // '00:00:00'::TIME::TIMETZ matches '00:00:00'::TIMETZ.
  int32_t offset;
  if (!TryGetTimeTZOffset(calendar, offset)) {
    auto error_message = TimeTZOffsetError(offset);
    bool all_converted = true;
    UnaryExecutor::Execute<SOURCE, dtime_tz_t>(
      source, result, count, [&](SOURCE input) -> std::optional<dtime_tz_t> {
        HandleCastError::AssignError(
          error_message, parameters,
          ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE);
        all_converted = false;
        return std::nullopt;
      });
    return all_converted;
  }

  UnaryExecutor::Execute<SOURCE, dtime_tz_t>(
    source, result, count, [&](SOURCE input) {
      if constexpr (std::is_same_v<SOURCE, dtime_t>) {
        return dtime_tz_t(input, offset);
      } else {
        return dtime_tz_t(Cast::Operation<SOURCE, dtime_t>(input), offset);
      }
    });
  return true;
}

template<typename SOURCE>
bool ICUToTimeTZ::CastFromTimestamp(Vector& source, Vector& result, idx_t count,
                                    CastParameters& parameters) {
  auto& cast_data = downCast<CastData>(*parameters.cast_data);
  auto& info = downCast<BindData>(*cast_data.info);
  CalendarPtr calendar(info.calendar->Copy());

  bool all_converted = true;
  UnaryExecutor::Execute<SOURCE, dtime_tz_t>(
    source, result, count, [&](SOURCE input) -> std::optional<dtime_tz_t> {
      if (!input.IsFinite()) {
        return std::nullopt;
      }
      timestamp_tz_t instant;
      dtime_tz_t output;
      std::string error_message;
      int errcode = ERRCODE_DATETIME_VALUE_OUT_OF_RANGE;
      if (ICUFromNaiveTimestamp::TryOperation(
            calendar.get(), Cast::Operation<SOURCE, timestamp_t>(input),
            instant, error_message)) {
        if (ToTimeTZ(calendar.get(), instant, output, error_message)) {
          return output;
        }
        errcode = ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE;
      }
      if (!error_message.empty()) {
        HandleCastError::AssignError(error_message, parameters, errcode);
        all_converted = false;
      }
      return std::nullopt;
    });
  return all_converted;
}

BoundCastInfo ICUToTimeTZ::BindCastFromTime(BindCastInput& input,
                                            const LogicalType& source,
                                            const LogicalType& target) {
  if (!input.context) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Missing context for TIME to TIMETZ cast."));
  }

  auto cast_data =
    std::make_unique<CastData>(BindData::Gregorian(*input.context));

  switch (source.id()) {
    case LogicalTypeId::TIME:
      return BoundCastInfo(CastFromTime<dtime_t>, std::move(cast_data));
    case LogicalTypeId::TIME_NS:
      return BoundCastInfo(CastFromTime<dtime_ns_t>, std::move(cast_data));
    case LogicalTypeId::TIMESTAMP:
      return BoundCastInfo(CastFromTimestamp<timestamp_t>,
                           std::move(cast_data));
    case LogicalTypeId::TIMESTAMP_SEC:
      return BoundCastInfo(CastFromTimestamp<timestamp_sec_t>,
                           std::move(cast_data));
    case LogicalTypeId::TIMESTAMP_MS:
      return BoundCastInfo(CastFromTimestamp<timestamp_ms_t>,
                           std::move(cast_data));
    case LogicalTypeId::TIMESTAMP_NS:
      return BoundCastInfo(CastFromTimestamp<timestamp_ns_t>,
                           std::move(cast_data));
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unimplemented type for local time to TIMETZ cast"));
  }
}

void ICUToTimeTZ::AddCasts(BuiltinFunctions& loader) {
  const auto implicit_cost =
    CastRules::ImplicitCast(LogicalType::TIMESTAMP_TZ, LogicalType::TIME_TZ);
  loader.AddCastFunction(LogicalType::TIMESTAMP_TZ, LogicalType::TIME_TZ,
                         BindCastToTimeTZ, implicit_cost);

  const auto ns_implicit_cost =
    CastRules::ImplicitCast(LogicalType::TIMESTAMP_TZ_NS, LogicalType::TIME_TZ);
  loader.AddCastFunction(LogicalType::TIMESTAMP_TZ_NS, LogicalType::TIME_TZ,
                         BindCastToTimeTZ, ns_implicit_cost);

  for (const auto& local :
       {LogicalType::TIME, LogicalType::TIME_NS, LogicalType::TIMESTAMP,
        LogicalType::TIMESTAMP_S, LogicalType::TIMESTAMP_MS,
        LogicalType::TIMESTAMP_NS}) {
    loader.AddCastFunction(
      local, LogicalType::TIME_TZ, BindCastFromTime,
      CastRules::ImplicitCast(local, LogicalType::TIME_TZ));
  }
}

struct ICUTimeZoneFunc : public ICUDateFunc {
  template<typename OP, typename SRC, typename DST>
  static void Execute(DataChunk& input, ExpressionState& state,
                      Vector& result) {
    auto& cache = downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));

    // Two cases: constant TZ, variable TZ
    D_ASSERT(input.ColumnCount() == 2);
    const auto& tz_vec = input.data[0];
    const auto& ts_vec = input.data[1];
    if (tz_vec.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (ConstantVector::IsNull(tz_vec)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("ICUTimeZone called with constant NULL tz"));
      }
      auto calendar =
        cache.GetCalendar(*ConstantVector::GetData<string_t>(tz_vec));
      const auto lut = ZoneLUT::Get(calendar->GetTimeZone());
      UnaryExecutor::Execute<SRC, DST>(ts_vec, result, [&](SRC ts) {
        DST converted;
        if (lut && ICUZoneCasts::Try(*lut, ts, converted)) {
          return converted;
        }
        return OP::Operation(calendar, ts);
      });
    } else {
      BinaryExecutor::Execute<string_t, SRC, DST>(
        tz_vec, ts_vec, result, [&](string_t tz_id, SRC ts) {
          if (ts.IsFinite()) {
            return OP::Operation(cache.GetCalendar(tz_id), ts);
          } else {
            return Cast::Operation<SRC, DST>(ts);
          }
        });
    }
  }

  static std::unique_ptr<FunctionData> BindDate(
    BindScalarFunctionInput& input) {
    input.GetBoundFunction().GetArguments()[1] = LogicalType::TIMESTAMP_TZ;
    return BindGregorian(input);
  }

  static void AddFunction(const Identifier& name, BuiltinFunctions& loader) {
    ScalarFunctionSet set{name};
    ScalarFunction ts_fun(
      {}, LogicalType::TIMESTAMP_TZ,
      Execute<ICUFromNaiveTimestamp, timestamp_t, timestamp_tz_t>,
      BindGregorian);
    ts_fun.GetSignature()
      .AddParameter("timezone", LogicalType::VARCHAR)
      .AddParameter("timestamp", LogicalType::TIMESTAMP);
    set.AddFunction(ts_fun);
    ScalarFunction tstz_fun(
      {}, LogicalType::TIMESTAMP,
      Execute<ICUToNaiveTimestamp, timestamp_tz_t, timestamp_t>, BindGregorian);
    tstz_fun.GetSignature()
      .AddParameter("timezone", LogicalType::VARCHAR)
      .AddParameter("timestamp", LogicalType::TIMESTAMP_TZ);
    set.AddFunction(tstz_fun);

    ScalarFunction date_fun(
      {}, LogicalType::TIMESTAMP,
      Execute<ICUToNaiveTimestamp, timestamp_tz_t, timestamp_t>, BindDate);
    date_fun.GetSignature()
      .AddParameter("timezone", LogicalType::VARCHAR)
      .AddParameter("timestamp", LogicalType::DATE);
    set.AddFunction(date_fun);

    ScalarFunction timetz_fun({}, LogicalType::TIME_TZ,
                              Execute<ICUToTimeTZ, dtime_tz_t, dtime_tz_t>,
                              BindGregorian);
    timetz_fun.GetSignature()
      .AddParameter("timezone", LogicalType::VARCHAR)
      .AddParameter("timestamp", LogicalType::TIME_TZ);
    set.AddFunction(timetz_fun);

    ScalarFunction timens_fun(
      {}, LogicalType::TIMESTAMP_TZ_NS,
      Execute<ICUFromNaiveTimestamp, timestamp_ns_t, timestamp_tz_ns_t>,
      BindGregorian);
    timens_fun.GetSignature()
      .AddParameter("timezone", LogicalType::VARCHAR)
      .AddParameter("timestamp", LogicalType::TIMESTAMP_NS);
    set.AddFunction(timens_fun);

    ScalarFunction timetzns_fun(
      {}, LogicalType::TIMESTAMP_NS,
      Execute<ICUToNaiveTimestamp, timestamp_tz_ns_t, timestamp_ns_t>,
      BindGregorian);
    timetzns_fun.GetSignature()
      .AddParameter("timezone", LogicalType::VARCHAR)
      .AddParameter("timestamp", LogicalType::TIMESTAMP_TZ_NS);
    set.AddFunction(timetzns_fun);

    set.ApplyToFunctions([](ScalarFunction& func) {
      func.SetFallible();
      func.SetInitStateCallback(InitCalendarCache);
      if (func.GetReturnType().id() != LogicalTypeId::TIME_TZ) {
        func.SetStatisticsCallback(ICUTimeZoneStats::Propagate);
      }
    });
    loader.AddFunction(set);
  }
};

timestamp_tz_t ICUDateFunc::FromNaive(Calendar* calendar, timestamp_t naive) {
  return ICUFromNaiveTimestamp::Operation(calendar, naive);
}

bool ICUDateFunc::TryFromNaive(Calendar* calendar, timestamp_t naive,
                               timestamp_tz_t& result, std::string& error) {
  return ICUFromNaiveTimestamp::TryOperation(calendar, naive, result, error);
}

void RegisterICUTimeZoneFunctions(BuiltinFunctions& loader) {
  // Table functions
  TableFunction tz_names("pg_timezone_names", {}, ICUTimeZoneFunction,
                         ICUTimeZoneBind, ICUTimeZoneInit);
  loader.AddFunction(tz_names);

  // Scalar functions
  ICUTimeZoneFunc::AddFunction("timezone", loader);
  ICULocalTimestampFunc::AddFunction("current_localtimestamp", loader);
  ICULocalTimeFunc::AddFunction("current_localtime", loader);

  // Casts
  ICUFromNaiveTimestamp::AddCasts(loader);
  ICUToNaiveTimestamp::AddCasts(loader);
  ICUToTimeTZ::AddCasts(loader);
}

}  // namespace duckdb
