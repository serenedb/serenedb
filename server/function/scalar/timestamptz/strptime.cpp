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

#include "server/function/scalar/timestamptz/strptime.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/values/text.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/function/scalar/timestamptz/bucket.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/scalar_fast.hpp"
#include "server/function/scalar/timestamptz/zone_casts.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct ICUStrptime : public ICUDateFunc {
  using ParseResult = StrpTimeFormat::ParseResult;

  struct ICUStrptimeBindData : public BindData {
    ICUStrptimeBindData(ClientContext& context, const StrpTimeFormat& format)
      : BindData(context), formats(1, format) {}
    ICUStrptimeBindData(ClientContext& context,
                        std::vector<StrpTimeFormat> formats_p)
      : BindData(context), formats(std::move(formats_p)) {}
    ICUStrptimeBindData(const ICUStrptimeBindData& other) = default;

    std::vector<StrpTimeFormat> formats;

    bool Equals(const FunctionData& other_p) const override {
      auto& other = downCast<ICUStrptimeBindData>(other_p);
      if (formats.size() != other.formats.size()) {
        return false;
      }
      for (size_t i = 0; i < formats.size(); ++i) {
        if (formats[i].format_specifier != other.formats[i].format_specifier) {
          return false;
        }
      }
      return true;
    }
    std::unique_ptr<FunctionData> Copy() const override {
      return std::make_unique<ICUStrptimeBindData>(*this);
    }
  };

  static void ParseFormatSpecifier(string_t& format_specifier,
                                   StrpTimeFormat& format) {
    format.format_specifier = format_specifier.AsView();
    const auto error =
      StrTimeFormat::ParseFormatSpecifier(format.format_specifier, format);
    if (!error.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                      ERR_MSG("Failed to parse format specifier ",
                              format.format_specifier, ": ", error));
    }
  }

  static uint64_t SetFields(Calendar* calendar, const ParseResult& parsed,
                            const StrpTimeFormat& format, uint64_t fraction,
                            uint64_t fraction_per_msec) {
    // Get the parts in the current time zone
    calendar->Set(CAL_EXTENDED_YEAR,
                  parsed.data[0]);  // strptime doesn't understand eras
    calendar->Set(CAL_MONTH, parsed.data[1] - 1);
    calendar->Set(CAL_DATE, parsed.data[2]);
    calendar->Set(CAL_HOUR_OF_DAY, parsed.data[3]);
    calendar->Set(CAL_MINUTE, parsed.data[4]);
    calendar->Set(CAL_SECOND, parsed.data[5]);
    calendar->Set(CAL_MILLISECOND,
                  UnsafeNumericCast<int32_t>(fraction / fraction_per_msec));

    // This overrides the TZ setting, so only use it if an offset was parsed.
    if (format.HasFormatSpecifier(StrTimeSpecifier::UTC_OFFSET)) {
      calendar->Set(
        CAL_ZONE_OFFSET,
        UnsafeNumericCast<int32_t>(parsed.data[7] * Interval::MSECS_PER_SEC));
      calendar->Set(CAL_DST_OFFSET, 0);
    } else {
      calendar->Clear(CAL_ZONE_OFFSET);
      calendar->Clear(CAL_DST_OFFSET);
    }
    return fraction % fraction_per_msec;
  }

  static bool TryGetInstant(Calendar* calendar, const ParseResult& parsed,
                            const StrpTimeFormat& format,
                            timestamp_tz_t& result) {
    return TryGetTime(calendar,
                      SetFields(calendar, parsed, format, parsed.GetMicros(),
                                Interval::MICROS_PER_MSEC),
                      result);
  }

  static bool TryGetInstant(Calendar* calendar, const ParseResult& parsed,
                            const StrpTimeFormat& format,
                            timestamp_tz_ns_t& result) {
    return TryGetTimeNS(calendar,
                        SetFields(calendar, parsed, format, parsed.data[6],
                                  Interval::NANOS_PER_MSEC),
                        result);
  }

  static bool TryFromOffset(ParseResult& parsed, timestamp_tz_t& result) {
    timestamp_t instant;
    if (!parsed.TryTo(instant)) {
      return false;
    }
    result.value = instant.value;
    return true;
  }

  static bool TryFromOffset(ParseResult& parsed, timestamp_tz_ns_t& result) {
    timestamp_ns_t instant;
    if (!parsed.TryTo(instant)) {
      return false;
    }
    result.value = instant.value;
    return true;
  }

  template<typename T>
  static bool TryGetWithoutCalendar(ParseResult& parsed,
                                    const StrpTimeFormat& format,
                                    bool gregorian, T& result) {
    return gregorian && parsed.tz.empty() &&
           format.HasFormatSpecifier(StrTimeSpecifier::UTC_OFFSET) &&
           TryFromOffset(parsed, result);
  }

  template<typename T>
  static T ParseOne(CalendarCacheState& cache, string_t input,
                    std::span<const StrpTimeFormat> formats, bool gregorian) {
    ParseResult parsed;
    for (auto& format : formats) {
      if (!format.Parse(input, parsed)) {
        continue;
      }
      if (parsed.is_special) {
        return T(parsed.ToTimestamp().value);
      }
      T result;
      if (TryGetWithoutCalendar(parsed, format, gregorian, result)) {
        return result;
      }
      if (!TryGetInstant(parsed.tz.empty() ? cache.GetBaseCalendar()
                                           : cache.GetCalendar(parsed.tz),
                         parsed, format, result)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
          ERR_MSG(
            "ICU date overflows ",
            std::is_same_v<T, timestamp_tz_t> ? "timestamp" : "timestamp_ns",
            " range"));
      }
      return result;
    }

    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
      ERR_MSG(parsed.FormatError(input.AsView(), formats[0].format_specifier)));
  }

  template<typename T>
  static void Parse(DataChunk& args, ExpressionState& state, Vector& result) {
    D_ASSERT(args.ColumnCount() == 2);
    const auto& str_arg = args.data[0];

    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<ICUStrptimeBindData>(*func_expr.BindInfo());
    auto& cache = downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));

    D_ASSERT(args.data[1].GetVectorType() == VectorType::CONSTANT_VECTOR);
    const auto gregorian = info.IsGregorian();
    UnaryExecutor::Execute<string_t, T>(str_arg, result, [&](string_t input) {
      return ParseOne<T>(cache, input, info.formats, gregorian);
    });
  }

  template<typename T>
  static std::optional<T> TryParseOne(CalendarCacheState& cache, string_t input,
                                      std::span<const StrpTimeFormat> formats,
                                      bool gregorian) {
    ParseResult parsed;
    for (auto& format : formats) {
      if (!format.Parse(input, parsed)) {
        continue;
      }
      if (parsed.is_special) {
        return T(parsed.ToTimestamp().value);
      }
      T result;
      if (TryGetWithoutCalendar(parsed, format, gregorian, result)) {
        return result;
      }
      auto calendar = parsed.tz.empty() ? cache.GetBaseCalendar()
                                        : cache.TryGetCalendar(parsed.tz);
      if (calendar && TryGetInstant(calendar, parsed, format, result)) {
        return result;
      }
    }
    return std::nullopt;
  }

  template<typename T>
  static void TryParse(DataChunk& args, ExpressionState& state,
                       Vector& result) {
    D_ASSERT(args.ColumnCount() == 2);
    const auto& str_arg = args.data[0];
    const auto& fmt_arg = args.data[1];

    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<ICUStrptimeBindData>(*func_expr.BindInfo());
    auto& cache = downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));

    D_ASSERT(fmt_arg.GetVectorType() == VectorType::CONSTANT_VECTOR);

    if (ConstantVector::IsNull(fmt_arg)) {
      ConstantVector::SetNull(result, count_t(args.size()));
    } else {
      const auto gregorian = info.IsGregorian();
      UnaryExecutor::Execute<string_t, T>(str_arg, result, [&](string_t input) {
        return TryParseOne<T>(cache, input, info.formats, gregorian);
      });
    }
  }

  static bind_scalar_function_t bind_strptime;  // NOLINT

  static std::unique_ptr<FunctionData> StrpTimeBindFunction(
    BindScalarFunctionInput& input) {
    auto& context = input.GetClientContext();
    auto& bound_function = input.GetBoundFunction();

    const bool is_try = (bound_function.GetName() == "try_strptime");
    scalar_function_t function =
      is_try ? TryParse<timestamp_tz_t> : Parse<timestamp_tz_t>;
    Value format_value = input.GetConstant(1);
    std::string format_string;
    StrpTimeFormat format;
    bool has_tz = false;
    bool has_ns = false;
    if (format_value.IsNull()) {
      ;
    } else if (format_value.type().id() == LogicalTypeId::VARCHAR) {
      format_string = format_value.ToString();
      format.format_specifier = format_string;
      std::string error =
        StrTimeFormat::ParseFormatSpecifier(format_string, format);
      if (!error.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                        ERR_MSG("Failed to parse format specifier ",
                                format_string, ": ", error));
      }

      // If we have a time zone, we should use ICU for parsing and return a TSTZ
      // instead.
      has_tz = has_tz || format.HasFormatSpecifier(StrTimeSpecifier::TZ_NAME);
      has_ns = has_ns ||
               format.HasFormatSpecifier(StrTimeSpecifier::NANOSECOND_PADDED);
      if (has_tz) {
        if (has_ns) {
          function =
            is_try ? TryParse<timestamp_tz_ns_t> : Parse<timestamp_tz_ns_t>;
        }
        bound_function.SetFunctionCallback(function);
        bound_function.SetInitStateCallback(InitCalendarCache);
        bound_function.SetReturnType(has_ns ? LogicalType::TIMESTAMP_TZ_NS
                                            : LogicalType::TIMESTAMP_TZ);
        return std::make_unique<ICUStrptimeBindData>(context, format);
      }
    } else if (format_value.type() == LogicalType::LIST(LogicalType::VARCHAR)) {
      const auto& children = ListValue::GetChildren(format_value);
      if (children.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("strptime format list must not be empty"));
      }
      std::vector<StrpTimeFormat> formats;
      formats.reserve(children.size());
      for (const auto& child : children) {
        format_string = child.ToString();
        format.format_specifier = format_string;
        std::string error =
          StrTimeFormat::ParseFormatSpecifier(format_string, format);
        if (!error.empty()) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                          ERR_MSG("Failed to parse format specifier ",
                                  format_string, ": ", error));
        }
        // If any format has UTC offsets or names, then we have to produce TSTZ
        has_tz = has_tz || format.HasFormatSpecifier(StrTimeSpecifier::TZ_NAME);
        has_tz =
          has_tz || format.HasFormatSpecifier(StrTimeSpecifier::UTC_OFFSET);
        has_ns = has_ns ||
                 format.HasFormatSpecifier(StrTimeSpecifier::NANOSECOND_PADDED);
        formats.emplace_back(format);
      }
      if (has_tz) {
        if (has_ns) {
          function =
            is_try ? TryParse<timestamp_tz_ns_t> : Parse<timestamp_tz_ns_t>;
        }
        bound_function.SetFunctionCallback(function);
        bound_function.SetInitStateCallback(InitCalendarCache);
        bound_function.SetReturnType(has_ns ? LogicalType::TIMESTAMP_TZ_NS
                                            : LogicalType::TIMESTAMP_TZ);
        return std::make_unique<ICUStrptimeBindData>(context, formats);
      }
    }

    // Fall back to faster, non-TZ parsing
    bound_function.SetBindCallback(bind_strptime);
    return bind_strptime(input);
  }

  static void TailPatch(const Identifier& name, BuiltinFunctions& loader,
                        std::span<const LogicalType> types) {
    // Find the old function
    auto& scalar_function = loader.GetFunction(name);
    auto& functions = scalar_function.functions.functions;
    optional_idx best_index;
    for (idx_t i = 0; i < functions.size(); i++) {
      const auto& sig = functions[i]->GetSignature();
      if (sig.GetParameterCount() != types.size()) {
        continue;
      }

      auto match = true;
      for (idx_t j = 0; j < sig.GetParameterCount(); j++) {
        if (sig.GetParameter(j).GetType() != types[j]) {
          match = false;
          break;
        }
      }
      if (!match) {
        continue;
      }

      best_index = i;
      break;
    }
    if (!best_index.IsValid()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("ICU - Function for TailPatch not found"));
    }
    // the overloads are immutable - swap in a patched copy
    auto patched =
      std::make_shared<ScalarFunction>(*functions[best_index.GetIndex()]);
    bind_strptime = patched->GetBindCallback();
    patched->SetBindCallback(StrpTimeBindFunction);
    functions[best_index.GetIndex()] = std::move(patched);
  }

  static void AddBinaryTimestampFunction(const Identifier& name,
                                         BuiltinFunctions& loader) {
    TailPatch(name, loader, {LogicalType::VARCHAR, LogicalType::VARCHAR});
    TailPatch(name, loader,
              {LogicalType::VARCHAR, LogicalType::LIST(LogicalType::VARCHAR)});
  }

  static std::optional<timestamp_tz_t> VarcharToTimestampTZUS(
    CalendarCacheState& cache, string_t input, CastParameters& parameters,
    optional_ptr<int32_t> nanos = nullptr) {
    timestamp_t us;
    const auto str = input.GetData();
    const auto len = input.GetSize();
    string_t tz(nullptr, 0);
    bool has_offset = false;
    auto success = Timestamp::TryConvertTimestampTZ(
      str, len, us, true, has_offset, tz, nanos, parameters.strict);
    if (success != TimestampCastResult::SUCCESS) {
      const bool out_of_range = success == TimestampCastResult::ERROR_RANGE;
      HandleCastError::AssignError(
        out_of_range ? Timestamp::RangeError(input.AsView())
                     : Timestamp::FormatError(input.AsView()),
        parameters,
        out_of_range ? ERRCODE_DATETIME_FIELD_OVERFLOW
                     : ERRCODE_INVALID_DATETIME_FORMAT);
      return std::nullopt;
    } else if (!has_offset) {
      const auto& lut =
        downCast<BindData>(*downCast<CastData>(*parameters.cast_data).info).lut;
      timestamp_tz_t instant;
      if (!tz.GetSize() && lut && ICUZoneCasts::Try(*lut, us, instant)) {
        return instant;
      }
      // Convert parts to a TZ (default or parsed) if no offset was provided
      auto calendar =
        tz.GetSize() ? cache.TryGetCalendar(tz) : cache.GetBaseCalendar();
      if (!calendar) {
        HandleCastError::AssignError(cache.GetError(tz), parameters,
                                     ERRCODE_INVALID_PARAMETER_VALUE);
        return std::nullopt;
      }

      // Now get the parts in the given time zone
      timestamp_tz_t result;
      std::string error_msg;
      if (!TryFromNaive(calendar, us, result, error_msg)) {
        HandleCastError::AssignError(error_msg, parameters,
                                     ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
        return std::nullopt;
      }
      return result;
    }

    return timestamp_tz_t(us);
  }

  static std::optional<timestamp_tz_ns_t> VarcharToTimestampTZNS(
    CalendarCacheState& cache, string_t input, CastParameters& parameters) {
    int32_t nanos = 0;
    const auto us = VarcharToTimestampTZUS(cache, input, parameters, &nanos);
    if (!us) {
      return std::nullopt;
    }
    timestamp_ns_t result;
    if (!Timestamp::TryFromTimestampNanos(timestamp_t(us->value), nanos,
                                          result)) {
      HandleCastError::AssignError(Timestamp::RangeError(input.AsView()),
                                   parameters, ERRCODE_DATETIME_FIELD_OVERFLOW);
      return std::nullopt;
    }
    return timestamp_tz_ns_t(result);
  }

  static bool VarcharToTimestampTZ(Vector& source, Vector& result, idx_t count,
                                   CastParameters& parameters) {
    auto& cache = downCast<CalendarCacheState>(*parameters.local_state);

    bool all_converted = true;
    UnaryExecutor::Execute<string_t, timestamp_tz_t>(
      source, result, count, [&](string_t input) {
        auto converted = VarcharToTimestampTZUS(cache, input, parameters);
        all_converted = all_converted && converted;
        return converted;
      });
    return all_converted;
  }

  static bool VarcharToTimestampTZNS(Vector& source, Vector& result,
                                     idx_t count, CastParameters& parameters) {
    auto& cache = downCast<CalendarCacheState>(*parameters.local_state);

    bool all_converted = true;
    UnaryExecutor::Execute<string_t, timestamp_tz_ns_t>(
      source, result, count, [&](string_t input) {
        auto converted = VarcharToTimestampTZNS(cache, input, parameters);
        all_converted = all_converted && converted;
        return converted;
      });
    return all_converted;
  }

  static bool VarcharToTimeTZ(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters) {
    auto& info = GetInfo(*parameters.cast_data);
    auto& cache = downCast<CalendarCacheState>(*parameters.local_state);
    CalendarPtr cal(info.calendar->Copy());
    const auto& session_zone = cal->GetTimeZone();
    const auto today = LocalToday(session_zone, cal->GetTime());

    bool all_converted = true;
    UnaryExecutor::Execute<string_t, dtime_tz_t>(
      source, result, count, [&](string_t input) -> std::optional<dtime_tz_t> {
        dtime_tz_t result;
        const auto str = input.GetData();
        const auto len = input.GetSize();
        bool has_offset = false;
        string_t zone(nullptr, 0);
        std::optional<timestamp_t> local;
        idx_t pos = 0;
        if (!Time::TryConvertTimeTZ(str, len, pos, result, has_offset, zone,
                                    local, false)) {
          HandleCastError::AssignStringToTimeError(input, parameters);
          all_converted = false;
          return std::nullopt;
        }
        if (has_offset) {
          return result;
        }
        const auto tz =
          zone.GetSize() ? cache.TryGetTimeZone(zone) : &session_zone;
        const auto at =
          local ? *local : timestamp_t(today.value + result.time().value);
        int32_t offset;
        if (!tz || !TryGetTimeTZInputOffset(*tz, zone.AsView(), at,
                                            local.has_value(), offset)) {
          HandleCastError::AssignStringToTimeError(input, parameters);
          all_converted = false;
          return std::nullopt;
        }
        if (offset < dtime_tz_t::MIN_OFFSET ||
            offset > dtime_tz_t::MAX_OFFSET) {
          HandleCastError::AssignError(
            TimeTZOffsetError(offset), parameters,
            ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE);
          all_converted = false;
          return std::nullopt;
        }
        return dtime_tz_t(result.time(), offset);
      });
    return all_converted;
  }

  static BoundCastInfo BindCastFromVarchar(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target) {
    if (!input.context) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Missing context for VARCHAR to TIME/TIMESTAMPTZ cast."));
    }

    auto cast_data =
      std::make_unique<CastData>(std::make_unique<BindData>(*input.context));

    switch (target.id()) {
      case LogicalTypeId::TIMESTAMP_TZ:
        return BoundCastInfo(VarcharToTimestampTZ, std::move(cast_data),
                             InitCastCalendarCache);
      case LogicalTypeId::TIMESTAMP_TZ_NS:
        return BoundCastInfo(VarcharToTimestampTZNS, std::move(cast_data),
                             InitCastCalendarCache);
      case LogicalTypeId::TIME_TZ:
        return BoundCastInfo(VarcharToTimeTZ, std::move(cast_data),
                             InitCastCalendarCache);
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Unsupported type for VARCHAR to TIME/TIMESTAMPTZ cast."));
    }
  }

  static void AddCasts(BuiltinFunctions& loader) {
    loader.AddCastFunction(LogicalType::VARCHAR, LogicalType::TIMESTAMP_TZ,
                           BindCastFromVarchar);
    loader.AddCastFunction(LogicalType::VARCHAR, LogicalType::TIMESTAMP_TZ_NS,
                           BindCastFromVarchar);
    loader.AddCastFunction(LogicalType::VARCHAR, LogicalType::TIME_TZ,
                           BindCastFromVarchar);
  }
};

bind_scalar_function_t ICUStrptime::bind_strptime = nullptr;  // NOLINT

TimestampTzReader::TimestampTzReader(ClientContext& context)
  : TimestampTzReader(ICUDateFunc::BindData(context)) {}

namespace {

template<typename T, typename Read>
bool TryReadText(ICUDateFunc::CalendarCacheState& calendars, string_t text,
                 const StrpTimeFormat& format, bool gregorian,
                 CastParameters& parameters, T& result, Read&& read) {
  std::optional<T> value;
  if (!format.Empty()) {
    value =
      ICUStrptime::TryParseOne<T>(calendars, text, {&format, 1}, gregorian);
  }
  if (!value) {
    value = read(calendars, text, parameters);
  }
  if (value) {
    result = *value;
  }
  return value.has_value();
}

}  // namespace

bool TimestampTzReader::TryRead(string_t text, const StrpTimeFormat& format,
                                timestamp_tz_t& result) {
  return TryReadText(
    _calendars, text, format, _gregorian, _parameters, result,
    [](auto& calendars, string_t input, CastParameters& parameters) {
      return ICUStrptime::VarcharToTimestampTZUS(calendars, input, parameters);
    });
}

bool TimestampTzReader::TryRead(string_t text, const StrpTimeFormat& format,
                                timestamp_tz_ns_t& result) {
  return TryReadText(
    _calendars, text, format, _gregorian, _parameters, result,
    [](auto& calendars, string_t input, CastParameters& parameters) {
      return ICUStrptime::VarcharToTimestampTZNS(calendars, input, parameters);
    });
}

struct ICUStrftime : public ICUDateFunc {
  static void ParseFormatSpecifier(const string_t& format_str,
                                   StrfTimeFormat& format) {
    const auto format_specifier = format_str.GetString();
    const auto error =
      StrTimeFormat::ParseFormatSpecifier(format_specifier, format);
    if (!error.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                      ERR_MSG("Failed to parse format specifier ",
                              format_specifier, ": ", error));
    }
  }

  static string_t Operation(Calendar* calendar, timestamp_tz_t input,
                            const char* tz_name, StrfTimeFormat& format,
                            Vector& result) {
    // Get the parts in the given time zone
    uint64_t micros = SetTime(calendar, input);

    int32_t data[8];
    data[0] = ExtractField(
      calendar, CAL_EXTENDED_YEAR);  // strftime doesn't understand eras.
    data[1] = ExtractField(calendar, CAL_MONTH) + 1;
    data[2] = ExtractField(calendar, CAL_DATE);
    data[3] = ExtractField(calendar, CAL_HOUR_OF_DAY);
    data[4] = ExtractField(calendar, CAL_MINUTE);
    data[5] = ExtractField(calendar, CAL_SECOND);
    data[6] = UnsafeNumericCast<int32_t>(
      ExtractField(calendar, CAL_MILLISECOND) * Interval::MICROS_PER_MSEC +
      micros);

    data[7] = ExtractField(calendar, CAL_ZONE_OFFSET) +
              ExtractField(calendar, CAL_DST_OFFSET);
    data[7] /= Interval::MSECS_PER_SEC;

    const auto date = Date::FromDate(data[0], data[1], data[2]);

    const auto len = format.GetLength(date, data, tz_name);
    string_t target = StringVector::EmptyString(result, len);
    format.FormatString(date, data, tz_name, target.GetDataWriteable());
    target.Finalize();

    return target;
  }

  static string_t Operation(Calendar* calendar, timestamp_tz_ns_t input,
                            const char* tz_name, StrfTimeFormat& format,
                            Vector& result) {
    // Get the parts in the given time zone
    uint64_t nanos = SetTimeNS(calendar, input);

    int32_t data[8];
    data[0] = ExtractField(
      calendar, CAL_EXTENDED_YEAR);  // strftime doesn't understand eras.
    data[1] = ExtractField(calendar, CAL_MONTH) + 1;
    data[2] = ExtractField(calendar, CAL_DATE);
    data[3] = ExtractField(calendar, CAL_HOUR_OF_DAY);
    data[4] = ExtractField(calendar, CAL_MINUTE);
    data[5] = ExtractField(calendar, CAL_SECOND);
    data[6] = UnsafeNumericCast<int32_t>(
      ExtractField(calendar, CAL_MILLISECOND) * Interval::NANOS_PER_MSEC +
      nanos);

    data[7] = ExtractField(calendar, CAL_ZONE_OFFSET) +
              ExtractField(calendar, CAL_DST_OFFSET);
    data[7] /= Interval::MSECS_PER_SEC;

    const auto date = Date::FromDate(data[0], data[1], data[2]);

    const auto len = format.GetLength(date, data, tz_name);
    string_t target = StringVector::EmptyString(result, len);
    format.FormatStringNS(date, data, tz_name, target.GetDataWriteable());
    target.Finalize();

    return target;
  }

  template<typename T, bool FORMAT_FIRST>
  static void ICUStrftimeFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
    D_ASSERT(args.ColumnCount() == 2);
    const auto& src_arg = args.data[FORMAT_FIRST];
    const auto& fmt_arg = args.data[!FORMAT_FIRST];

    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<BindData>(*func_expr.BindInfo());
    CalendarPtr calendar(info.calendar->Copy());
    const auto offset = TimeZone::FixedOffset(info.tz_setting);
    const auto zone = offset ? absl::StrCat("GMT", Time::UTCOffsetText(*offset))
                             : info.tz_setting;
    const auto tz_name = zone.c_str();

    if (fmt_arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      // Common case of constant part.
      if (ConstantVector::IsNull(fmt_arg)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("ICUStrfTime called with constant NULL format"));
      }
      StrfTimeFormat format;
      ParseFormatSpecifier(*ConstantVector::GetData<string_t>(fmt_arg), format);

      auto row = [&](T input) {
        return Operation(calendar.get(), input, tz_name, format, result);
      };
      if (ICUScalarFast::TryStrftime<T>(info, src_arg, args.size(), format,
                                        tz_name, result, row)) {
        return;
      }
      UnaryExecutor::Execute<T, string_t>(src_arg, result, [&](T input) {
        if (input.IsFinite()) {
          return row(input);
        } else {
          return StringVector::AddString(result, Date::ToInfinity(input));
        }
      });
    } else {
      auto row = [&](T input, string_t format_specifier) {
        StrfTimeFormat format;
        ParseFormatSpecifier(format_specifier, format);
        return Operation(calendar.get(), input, tz_name, format, result);
      };
      if (ICUScalarFast::TryStrftimeDynamic<T>(
            info, src_arg, fmt_arg, args.size(), tz_name, result, row)) {
        return;
      }
      BinaryExecutor::Execute<T, string_t, string_t>(
        src_arg, fmt_arg, result, [&](T input, string_t format_specifier) {
          if (input.IsFinite()) {
            return row(input, format_specifier);
          } else {
            return StringVector::AddString(result, Date::ToInfinity(input));
          }
        });
    }
  }

  template<typename T>
  static void AddOrders(ScalarFunctionSet& set, const LogicalType& type) {
    ScalarFunction value_first({}, LogicalType::VARCHAR,
                               ICUStrftimeFunction<T, false>, Bind);
    value_first.GetSignature()
      .AddParameter("data", type)
      .AddParameter("format", LogicalType::VARCHAR);
    value_first.SetBucketRewriteCallback(ICUStrfTimeBucketRewrite);
    set.AddFunction(std::move(value_first));
    ScalarFunction format_first({}, LogicalType::VARCHAR,
                                ICUStrftimeFunction<T, true>, Bind);
    format_first.GetSignature()
      .AddParameter("format", LogicalType::VARCHAR)
      .AddParameter("data", type);
    set.AddFunction(std::move(format_first));
  }

  static void AddBinaryTimestampFunction(const Identifier& name,
                                         BuiltinFunctions& loader) {
    ScalarFunctionSet set{name};
    AddOrders<timestamp_tz_t>(set, LogicalType::TIMESTAMP_TZ);
    AddOrders<timestamp_tz_ns_t>(set, LogicalType::TIMESTAMP_TZ_NS);
    // throws for unsupported format specifiers
    set.SetFallible();
    loader.AddFunction(set);
  }

  template<typename T>
  static string_t CastOperation(const TimestampTzZone* zone, T input,
                                Vector& result) {
    char text[TIMESTAMP_TZ_TEXT_MAX];
    const auto end = WriteDuckDBTimestampTz(input, zone, text);
    return StringVector::AddString(result, text,
                                   NumericCast<idx_t>(end - text));
  }

  template<typename T>
  static bool CastToVarchar(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
    auto& info = GetInfo(*parameters.cast_data);
    const auto zone = info.zone.get();
    UnaryExecutor::Execute<T, string_t>(source, result, count, [&](T input) {
      return CastOperation<T>(zone, input, result);
    });
    return true;
  }

  static BoundCastInfo BindCastToVarchar(BindCastInput& input,
                                         const LogicalType& source,
                                         const LogicalType& target) {
    if (!input.context) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Missing context for TIMESTAMPTZ to VARCHAR cast."));
    }

    auto cast_data =
      std::make_unique<CastData>(std::make_unique<BindData>(*input.context));

    switch (source.id()) {
      case LogicalTypeId::TIMESTAMP_TZ:
        return BoundCastInfo(CastToVarchar<timestamp_tz_t>,
                             std::move(cast_data));
      case LogicalTypeId::TIMESTAMP_TZ_NS:
        return BoundCastInfo(CastToVarchar<timestamp_tz_ns_t>,
                             std::move(cast_data));
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Unexpected TIMESTAMPTZ type to VARCHAR cast."));
    }
  }

  static void AddCasts(BuiltinFunctions& loader) {
    loader.AddCastFunction(LogicalType::TIMESTAMP_TZ, LogicalType::VARCHAR,
                           BindCastToVarchar);
    loader.AddCastFunction(LogicalType::TIMESTAMP_TZ_NS, LogicalType::VARCHAR,
                           BindCastToVarchar);
  }
};

void RegisterICUStrptimeFunctions(BuiltinFunctions& loader) {
  ICUStrptime::AddBinaryTimestampFunction("strptime", loader);
  ICUStrptime::AddBinaryTimestampFunction("try_strptime", loader);

  ICUStrftime::AddBinaryTimestampFunction("strftime", loader);

  // Add string casts
  ICUStrptime::AddCasts(loader);
  ICUStrftime::AddCasts(loader);
}

}  // namespace duckdb
