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
#include "iresearch/types/logical_type_axis.hpp"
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
      if (eid.contains('/')) {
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

//! Converts between local time and instants in both directions, 'OP' does it
//! for a finite timestamp in microseconds
template<typename OP>
struct ICUNaiveConversion : public ICUDateFunc {
  template<typename SRC>
  using Converted = timestamp_base_t<SRC::PRECISION, !SRC::TIMEZONED>;

  //! Non-throwing form, so a TRY_CAST can turn the failure into NULL rather
  //! than an error. The error text is returned for the throwing form and for
  //! CastParameters, keeping both spellings identical.
  template<typename SRC>
  static bool TryOperation(Calendar* calendar, SRC input,
                           Converted<SRC>& result, std::string& error) {
    if constexpr (SRC::PRECISION == Interval::MICROS_PER_SEC) {
      if (!input.IsFinite()) {
        result = Converted<SRC>(input);
        return true;
      }
      return OP::TryConvert(calendar, input, result, error);
    } else {
      if (ICUZoneCasts::TryNanos(
            input, result, [&](auto micros, auto& converted) {
              return OP::TryConvert(calendar, micros, converted, error);
            })) {
        return true;
      }
      if (error.empty()) {
        error = "ICU date overflows timestamp_ns range";
      }
      return false;
    }
  }

  template<typename SRC>
  static Converted<SRC> Operation(Calendar* calendar, SRC input) {
    Converted<SRC> result;
    std::string error;
    if (!TryOperation(calendar, input, result, error)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG(error));
    }
    return result;
  }

  template<typename SRC>
  static bool TryRow(CalendarRows& rows, SRC input, Converted<SRC>& result) {
    std::string error;
    if (TryOperation(rows.GetCalendar(), input, result, error)) {
      return true;
    }
    rows.Fail(error);
    return false;
  }
};

static void AddImplicitCast(const LogicalType& source,
                            const LogicalType& target,
                            bind_cast_function_t bind) {
  CastFunctionSet::Get().RegisterCastFunction(
    source, target, bind, CastRules::ImplicitCast(source, target));
}

struct ICUFromNaiveTimestamp
  : public ICUNaiveConversion<ICUFromNaiveTimestamp> {
  static bool TryConvert(Calendar* calendar, timestamp_t naive,
                         timestamp_tz_t& result, std::string& error) {
    if (!TryGetTime(calendar, SetTimeParts(calendar, naive), result)) {
      error = "ICU date overflows timestamp range";
      return false;
    }
    return true;
  }

  static uint64_t SetTimeParts(Calendar* calendar, timestamp_t naive) {
    date_t local_date;
    dtime_t local_time;
    Timestamp::Convert(naive, local_date, local_time);

    int32_t year, mm, dd;
    Date::Convert(local_date, year, mm, dd);

    int32_t hr, mn, secs, frac;
    Time::Convert(local_time, hr, mn, secs, frac);

    calendar->Set(CAL_EXTENDED_YEAR, year);
    calendar->Set(CAL_MONTH, int32_t(mm - 1));
    calendar->Set(CAL_DATE, dd);
    calendar->Set(CAL_HOUR_OF_DAY, hr);
    calendar->Set(CAL_MINUTE, mn);
    calendar->Set(CAL_SECOND, secs);
    calendar->Set(CAL_MILLISECOND, frac / int32_t(Interval::MICROS_PER_MSEC));
    return uint64_t(frac % Interval::MICROS_PER_MSEC);
  }

  template<typename SRC, typename DST>
  static bool CastFromNaive(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
    CalendarRows rows(parameters);
    ICUZoneCasts::Execute<SRC, DST>(
      rows.GetTable(), source, result, count,
      [&](SRC input) -> std::optional<DST> {
        using NAIVE = timestamp_base_t<DST::PRECISION, false>;
        NAIVE naive;
        if (!TryCast::Operation(input, naive)) {
          if constexpr (std::is_same_v<SRC, date_t>) {
            rows.Fail(CastExceptionText<SRC, NAIVE>(input));
          } else {
            rows.Fail("Could not convert Timestamp to higher precision.");
          }
          return std::nullopt;
        }
        DST shifted;
        if (!TryRow(rows, naive, shifted)) {
          return std::nullopt;
        }
        return shifted;
      });
    return rows.AllConverted();
  }

  static BoundCastInfo BindCastFromNaive(BindCastInput& input,
                                         const LogicalType& source,
                                         const LogicalType& target) {
    auto cast_data =
      BindImplicitZone(input, "TIMESTAMP", "TIMESTAMP WITH TIME ZONE");
    using Sources = LogicalLocalTimestampTypes::With<
      LogicalTypeEntry<LogicalTypeId::DATE, date_t>>;
    return irs::Resolve<Sources>(source.id(), [&]<typename SRC> {
      return irs::Resolve<LogicalInstantTypes>(target.id(), [&]<typename DST> {
        return BoundCastInfo(CastFromNaive<SRC, DST>, std::move(cast_data));
      });
    });
  }

  static void AddCasts() {
    for (const auto& source : {LogicalType::TIMESTAMP, LogicalType::TIMESTAMP_S,
                               LogicalType::TIMESTAMP_MS,
                               LogicalType::TIMESTAMP_NS, LogicalType::DATE}) {
      AddImplicitCast(source, LogicalType::TIMESTAMP_TZ, BindCastFromNaive);
      AddImplicitCast(source, LogicalType::TIMESTAMP_TZ_NS, BindCastFromNaive);
    }
  }
};

struct ICUToNaiveTimestamp : public ICUNaiveConversion<ICUToNaiveTimestamp> {
  static bool TryConvert(Calendar* calendar, timestamp_tz_t instant,
                         timestamp_t& naive, std::string& error) {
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

  template<typename SRC, typename DST>
  static bool CastToNaive(Vector& source, Vector& result, idx_t count,
                          CastParameters& parameters) {
    CalendarRows rows(parameters);
    ICUZoneCasts::Execute<SRC, DST>(
      rows.GetTable(), source, result, count,
      [&](SRC input) -> std::optional<DST> {
        timestamp_base_t<SRC::PRECISION, false> naive;
        if (!TryRow(rows, input, naive)) {
          return std::nullopt;
        }
        DST output;
        if (TryCast::Operation(naive, output)) {
          return output;
        }
        if constexpr (TemporalCast::IS_TIME_WITHOUT_ZONE<DST>) {
          if (!naive.IsFinite()) {
            return std::nullopt;
          }
        }
        if constexpr (DST::PRECISION < SRC::PRECISION) {
          rows.Fail(CoarsenTimestamp::kOutOfRange);
        } else {
          rows.Fail("Could not convert Timestamp to higher precision.");
        }
        return std::nullopt;
      });
    return rows.AllConverted();
  }

  template<typename SRC, typename DST>
  static bool CastToNaiveFixed(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
    auto& info = GetInfo(*parameters.cast_data);
    ICUZoneCasts::FixedShiftCast<SRC, DST>(*info.lut, source, result, count);
    return true;
  }

  template<typename SRC, typename DST>
  static std::unique_ptr<BaseStatistics> CastToNaiveStatistics(
    CastStatisticsInput& input) {
    input.SetFunction(CastToNaive<SRC, DST>);
    auto& info = GetInfo(*input.CastData());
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
    auto cast_data = BindImplicitZone(input, "TIMESTAMP WITH TIME ZONE",
                                      magic_enum::enum_name(target.id()));
    using Targets = LogicalLocalTimestampTypes::Join<LogicalLocalTimeTypes>;
    return irs::Resolve<LogicalInstantTypes>(source.id(), [&]<typename SRC> {
      return irs::Resolve<Targets>(target.id(), [&]<typename DST> {
        return NaiveCast<SRC, DST>(std::move(cast_data));
      });
    });
  }

  static void AddCasts() {
    for (const auto& target :
         {LogicalType::TIMESTAMP, LogicalType::TIMESTAMP_S,
          LogicalType::TIMESTAMP_MS, LogicalType::TIMESTAMP_NS,
          LogicalType::TIME, LogicalType::TIME_NS}) {
      AddImplicitCast(LogicalType::TIMESTAMP_TZ, target, BindCastToNaive);
      AddImplicitCast(LogicalType::TIMESTAMP_TZ_NS, target, BindCastToNaive);
    }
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

template<typename SOURCE>
bool ICUToTimeTZ::CastToTimeTZ(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
  CalendarRows rows(parameters);
  ICUZoneCasts::Execute<SOURCE, dtime_tz_t>(
    rows.GetTable(), source, result, count,
    [&](SOURCE input) -> std::optional<dtime_tz_t> {
      timestamp_base_t<Interval::MICROS_PER_SEC, SOURCE::TIMEZONED> micros;
      if (!TryCast::Operation(input, micros)) {
        rows.Fail("Could not convert Timestamp to higher precision.");
        return std::nullopt;
      }
      timestamp_tz_t instant;
      if constexpr (SOURCE::TIMEZONED) {
        instant = micros;
      } else if (!ICUFromNaiveTimestamp::TryRow(rows, micros, instant)) {
        return std::nullopt;
      }
      dtime_tz_t output;
      std::string error;
      if (ToTimeTZ(rows.GetCalendar(), instant, output, error)) {
        return output;
      }
      if (!error.empty()) {
        rows.Fail(error, ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE);
      }
      return std::nullopt;
    });
  return rows.AllConverted();
}

template<typename SOURCE>
bool ICUToTimeTZ::CastFromTime(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
  auto& info = GetInfo(*parameters.cast_data);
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

BoundCastInfo ICUToTimeTZ::BindCastToTimeTZ(BindCastInput& input,
                                            const LogicalType& source,
                                            const LogicalType& target) {
  auto cast_data = BindCastZone(input);
  using Sources = LogicalInstantTypes::Join<LogicalLocalTimestampTypes>::Join<
    LogicalLocalTimeTypes>;
  return irs::Resolve<Sources>(source.id(), [&]<typename SOURCE> {
    if constexpr (TemporalCast::IS_TIME_WITHOUT_ZONE<SOURCE>) {
      return BoundCastInfo(CastFromTime<SOURCE>, std::move(cast_data));
    } else {
      return BoundCastInfo(CastToTimeTZ<SOURCE>, std::move(cast_data));
    }
  });
}

void ICUToTimeTZ::AddCasts() {
  for (const auto& source :
       {LogicalType::TIMESTAMP_TZ, LogicalType::TIMESTAMP_TZ_NS,
        LogicalType::TIME, LogicalType::TIME_NS, LogicalType::TIMESTAMP,
        LogicalType::TIMESTAMP_S, LogicalType::TIMESTAMP_MS,
        LogicalType::TIMESTAMP_NS}) {
    AddImplicitCast(source, LogicalType::TIME_TZ, BindCastToTimeTZ);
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
      const auto in_calendar = [&](SRC ts) {
        return OP::Operation(calendar, ts);
      };
      if constexpr (std::is_same_v<SRC, dtime_tz_t>) {
        UnaryExecutor::Execute<SRC, DST>(ts_vec, result, in_calendar);
      } else {
        ICUZoneCasts::Execute<SRC, DST>(lut ? *lut : ZoneLUT::Empty(), ts_vec,
                                        result, ts_vec.size(), in_calendar);
      }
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

int64_t SecondsOfZone(interval_t zone) {
  if (zone.months != 0 || zone.days != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("interval time zone \"", Interval::ToString(zone),
                            "\" must not include months or days"));
  }
  return zone.micros / Interval::MICROS_PER_SEC;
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
  ICUFromNaiveTimestamp::AddCasts();
  ICUToNaiveTimestamp::AddCasts();
  ICUToTimeTZ::AddCasts();
}

}  // namespace duckdb
