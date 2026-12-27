////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/icu/icu_strptime.hpp"

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/formats/value_text.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/function/scalar/strftime_format.hpp"
#include "iresearch/icu/icu_bucket.hpp"
#include "iresearch/icu/icu_datefunc.hpp"
#include "iresearch/icu/icu_helpers.hpp"
#include "iresearch/icu/icu_scalar_fast.hpp"
#include "iresearch/icu/icu_zone_lut_casts.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

TimestampComponents ICUHelpers::GetComponents(timestamp_tz_t ts,
                                              Calendar* calendar) {
  // Get the parts in the given time zone
  uint64_t micros = ICUDateFunc::SetTime(calendar, ts);

  TimestampComponents ts_data;
  ts_data.year = ICUDateFunc::ExtractField(calendar, CAL_EXTENDED_YEAR);
  ts_data.month = ICUDateFunc::ExtractField(calendar, CAL_MONTH) + 1;
  ts_data.day = ICUDateFunc::ExtractField(calendar, CAL_DATE);

  ts_data.hour = ICUDateFunc::ExtractField(calendar, CAL_HOUR_OF_DAY);
  ts_data.minute = ICUDateFunc::ExtractField(calendar, CAL_MINUTE);
  ts_data.second = ICUDateFunc::ExtractField(calendar, CAL_SECOND);
  ts_data.microsecond = UnsafeNumericCast<int32_t>(
    ICUDateFunc::ExtractField(calendar, CAL_MILLISECOND) *
      Interval::MICROS_PER_MSEC +
    micros);
  ts_data.nanosecond = 0;
  return ts_data;
}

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
      throw InvalidInputException("Failed to parse format specifier %s: %s",
                                  format.format_specifier, error);
    }
  }

  static uint64_t ToMicros(Calendar* calendar, const ParseResult& parsed,
                           const StrpTimeFormat& format) {
    // Get the parts in the current time zone
    uint64_t micros = parsed.GetMicros();
    calendar->Set(CAL_EXTENDED_YEAR,
                  parsed.data[0]);  // strptime doesn't understand eras
    calendar->Set(CAL_MONTH, parsed.data[1] - 1);
    calendar->Set(CAL_DATE, parsed.data[2]);
    calendar->Set(CAL_HOUR_OF_DAY, parsed.data[3]);
    calendar->Set(CAL_MINUTE, parsed.data[4]);
    calendar->Set(CAL_SECOND, parsed.data[5]);
    calendar->Set(CAL_MILLISECOND, UnsafeNumericCast<int32_t>(
                                     micros / Interval::MICROS_PER_MSEC));
    micros %= Interval::MICROS_PER_MSEC;

    // This overrides the TZ setting, so only use it if an offset was parsed.
    // Note that we don't bother/worry about the DST setting because the two
    // just combine.
    if (format.HasFormatSpecifier(StrTimeSpecifier::UTC_OFFSET)) {
      calendar->Set(
        CAL_ZONE_OFFSET,
        UnsafeNumericCast<int32_t>(parsed.data[7] * Interval::MSECS_PER_SEC));
    }

    return micros;
  }

  static uint64_t ToNanos(Calendar* calendar, const ParseResult& parsed,
                          const StrpTimeFormat& format) {
    // Get the parts in the current time zone
    uint64_t nanos = parsed.data[6];
    calendar->Set(CAL_EXTENDED_YEAR,
                  parsed.data[0]);  // strptime doesn't understand eras
    calendar->Set(CAL_MONTH, parsed.data[1] - 1);
    calendar->Set(CAL_DATE, parsed.data[2]);
    calendar->Set(CAL_HOUR_OF_DAY, parsed.data[3]);
    calendar->Set(CAL_MINUTE, parsed.data[4]);
    calendar->Set(CAL_SECOND, parsed.data[5]);
    calendar->Set(CAL_MILLISECOND,
                  UnsafeNumericCast<int32_t>(nanos / Interval::NANOS_PER_MSEC));
    nanos %= Interval::NANOS_PER_MSEC;

    // This overrides the TZ setting, so only use it if an offset was parsed.
    // Note that we don't bother/worry about the DST setting because the two
    // just combine.
    if (format.HasFormatSpecifier(StrTimeSpecifier::UTC_OFFSET)) {
      calendar->Set(
        CAL_ZONE_OFFSET,
        UnsafeNumericCast<int32_t>(parsed.data[7] * Interval::MSECS_PER_SEC));
    }

    return nanos;
  }

  static inline void ParseOne(Calendar* calendar, CalendarCacheState& cache,
                              string_t input,
                              std::vector<StrpTimeFormat>& formats,
                              timestamp_tz_t& result) {
    ParseResult parsed;
    for (auto& format : formats) {
      if (format.Parse(input, parsed)) {
        if (parsed.is_special) {
          result = timestamp_tz_t(parsed.ToTimestamp());
          return;
        } else {
          // Set TZ first, if any.
          if (!parsed.tz.empty()) {
            cache.SetTimeZone(calendar, parsed.tz);
          }

          result = GetTime(calendar, ToMicros(calendar, parsed, format));
          return;
        }
      }
    }

    throw InvalidInputException(
      parsed.FormatError(input, formats[0].format_specifier));
  }

  static inline void ParseOne(Calendar* calendar, CalendarCacheState& cache,
                              string_t input,
                              std::vector<StrpTimeFormat>& formats,
                              timestamp_tz_ns_t& result) {
    ParseResult parsed;
    for (auto& format : formats) {
      if (format.Parse(input, parsed)) {
        if (parsed.is_special) {
          result.value = parsed.ToTimestamp().value;
          return;
        } else {
          // Set TZ first, if any.
          if (!parsed.tz.empty()) {
            cache.SetTimeZone(calendar, parsed.tz);
          }
          result = GetTimeNS(calendar, ToNanos(calendar, parsed, format));
          return;
        }
      }
    }

    throw InvalidInputException(
      parsed.FormatError(input, formats[0].format_specifier));
  }

  template<typename T>
  static void Parse(DataChunk& args, ExpressionState& state, Vector& result) {
    D_ASSERT(args.ColumnCount() == 2);
    const auto& str_arg = args.data[0];
    const auto& fmt_arg = args.data[1];

    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<ICUStrptimeBindData>(*func_expr.BindInfo());
    auto& cache = downCast<CalendarCacheState>(
      *ExecuteFunctionState::GetFunctionState(state));
    CalendarPtr calendar_ptr(info.calendar->Copy());
    auto calendar = calendar_ptr.get();

    D_ASSERT(fmt_arg.GetVectorType() == VectorType::CONSTANT_VECTOR);
    UnaryExecutor::Execute<string_t, T>(str_arg, result, [&](string_t input) {
      T parsed;
      ParseOne(calendar, cache, input, info.formats, parsed);
      return parsed;
    });
  }

  static inline bool TryParseOne(Calendar* calendar, CalendarCacheState& cache,
                                 string_t input,
                                 std::vector<StrpTimeFormat>& formats,
                                 timestamp_tz_t& result) {
    ParseResult parsed;
    for (auto& format : formats) {
      if (format.Parse(input, parsed)) {
        if (parsed.is_special) {
          result.value = parsed.ToTimestamp().value;
          return true;
        } else if (parsed.tz.empty() ||
                   cache.TrySetTimeZone(calendar, parsed.tz)) {
          if (TryGetTime(calendar, ToMicros(calendar, parsed, format),
                         result)) {
            return true;
          }
        }
      }
    }

    return false;
  }

  static inline bool TryParseOne(Calendar* calendar, CalendarCacheState& cache,
                                 string_t input,
                                 std::vector<StrpTimeFormat>& formats,
                                 timestamp_tz_ns_t& result) {
    ParseResult parsed;
    for (auto& format : formats) {
      if (format.Parse(input, parsed)) {
        if (parsed.is_special) {
          result.value = parsed.ToTimestamp().value;
          return true;
        } else if (parsed.tz.empty() ||
                   cache.TrySetTimeZone(calendar, parsed.tz)) {
          if (TryGetTimeNS(calendar, ToNanos(calendar, parsed, format),
                           result)) {
            return true;
          }
        }
      }
    }

    return false;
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
    CalendarPtr calendar_ptr(info.calendar->Copy());
    auto calendar = calendar_ptr.get();

    D_ASSERT(fmt_arg.GetVectorType() == VectorType::CONSTANT_VECTOR);

    if (ConstantVector::IsNull(fmt_arg)) {
      ConstantVector::SetNull(result, count_t(args.size()));
    } else {
      UnaryExecutor::Execute<string_t, T>(
        str_arg, result, [&](string_t input) -> std::optional<T> {
          T result;
          if (TryParseOne(calendar, cache, input, info.formats, result)) {
            return result;
          }
          return std::nullopt;
        });
    }
  }

  static bind_scalar_function_t bind_strptime;  // NOLINT

  static std::unique_ptr<FunctionData> StrpTimeBindFunction(
    BindScalarFunctionInput& input) {
    auto& context = input.GetClientContext();
    auto& bound_function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();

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
        throw InvalidInputException("Failed to parse format specifier %s: %s",
                                    format_string, error);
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
        throw InvalidInputException("strptime format list must not be empty");
      }
      std::vector<StrpTimeFormat> formats;
      formats.reserve(children.size());
      for (const auto& child : children) {
        format_string = child.ToString();
        format.format_specifier = format_string;
        std::string error =
          StrTimeFormat::ParseFormatSpecifier(format_string, format);
        if (!error.empty()) {
          throw InvalidInputException("Failed to parse format specifier %s: %s",
                                      format_string, error);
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
                        const std::vector<LogicalType>& types) {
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
      throw InternalException("ICU - Function for TailPatch not found");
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
    std::vector<LogicalType> types{LogicalType::VARCHAR, LogicalType::VARCHAR};
    TailPatch(name, loader, types);

    types[1] = LogicalType::LIST(LogicalType::VARCHAR);
    TailPatch(name, loader, types);
  }

  static std::optional<timestamp_tz_t> VarcharToTimestampTZUS(
    CalendarPtr& cal, CalendarCacheState& cache, string_t input,
    CastParameters& parameters, optional_ptr<int32_t> nanos = nullptr) {
    timestamp_t us;
    const auto str = input.GetData();
    const auto len = input.GetSize();
    string_t tz(nullptr, 0);
    bool has_offset = false;
    auto success = Timestamp::TryConvertTimestampTZ(
      str, len, us, true, has_offset, tz, nanos, parameters.strict);
    if (success != TimestampCastResult::SUCCESS) {
      HandleCastError::AssignError(success == TimestampCastResult::ERROR_RANGE
                                     ? Timestamp::RangeError(input)
                                     : Timestamp::FormatError(input),
                                   parameters);
      return std::nullopt;
    } else if (!has_offset) {
      const auto& lut =
        downCast<BindData>(*downCast<CastData>(*parameters.cast_data).info).lut;
      timestamp_tz_t instant;
      if (!tz.GetSize() && lut && ICUZoneCasts::Try(*lut, us, instant)) {
        return instant;
      }
      // Convert parts to a TZ (default or parsed) if no offset was provided
      auto calendar = cal.get();

      // Change TZ if one was provided.
      if (tz.GetSize()) {
        std::string error_msg;
        cache.SetTimeZone(calendar, tz, &error_msg);
        if (!error_msg.empty()) {
          HandleCastError::AssignError(error_msg, parameters);
          return std::nullopt;
        }
      }

      // Now get the parts in the given time zone
      return FromNaive(calendar, us);
    }

    return timestamp_tz_t(us);
  }

  static bool VarcharToTimestampTZ(Vector& source, Vector& result, idx_t count,
                                   CastParameters& parameters) {
    auto& cast_data = downCast<CastData>(*parameters.cast_data);
    auto& info = downCast<BindData>(*cast_data.info);
    auto& cache = downCast<CalendarCacheState>(*parameters.local_state);
    CalendarPtr cal(info.calendar->Copy());

    bool all_converted = true;
    UnaryExecutor::Execute<string_t, timestamp_tz_t>(
      source, result, count, [&](string_t input) {
        auto converted = VarcharToTimestampTZUS(cal, cache, input, parameters);
        all_converted = all_converted && converted;
        return converted;
      });
    return all_converted;
  }

  static bool VarcharToTimestampTZNS(Vector& source, Vector& result,
                                     idx_t count, CastParameters& parameters) {
    auto& cast_data = downCast<CastData>(*parameters.cast_data);
    auto& info = downCast<BindData>(*cast_data.info);
    auto& cache = downCast<CalendarCacheState>(*parameters.local_state);
    CalendarPtr cal(info.calendar->Copy());

    bool all_converted = true;
    UnaryExecutor::Execute<string_t, timestamp_tz_ns_t>(
      source, result, count,
      [&](string_t input) -> std::optional<timestamp_tz_ns_t> {
        int32_t nanos = 0;
        auto ts_us =
          VarcharToTimestampTZUS(cal, cache, input, parameters, &nanos);
        if (!ts_us) {
          all_converted = false;
          return std::nullopt;
        }

        timestamp_t us(ts_us->value);
        timestamp_ns_t result;
        if (!Timestamp::TryFromTimestampNanos(us, nanos, result)) {
          HandleCastError::AssignError(Timestamp::RangeError(input),
                                       parameters);
          all_converted = false;
          return std::nullopt;
        }

        return timestamp_tz_ns_t(result);
      });
    return all_converted;
  }

  static bool VarcharToTimeTZ(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters) {
    auto& cast_data = downCast<CastData>(*parameters.cast_data);
    auto& info = downCast<BindData>(*cast_data.info);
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
          HandleCastError::AssignError(Time::ConversionError(input),
                                       parameters);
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
          HandleCastError::AssignError(Time::ConversionError(input),
                                       parameters);
          all_converted = false;
          return std::nullopt;
        }
        if (offset < dtime_tz_t::MIN_OFFSET ||
            offset > dtime_tz_t::MAX_OFFSET) {
          HandleCastError::AssignError(TimeTZOffsetError(offset), parameters);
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
      throw InternalException(
        "Missing context for VARCHAR to TIME/TIMESTAMPTZ cast.");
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
        throw InternalException(
          "Unsupported type for VARCHAR to TIME/TIMESTAMPTZ cast.");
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

struct ICUStrftime : public ICUDateFunc {
  static void ParseFormatSpecifier(const string_t& format_str,
                                   StrfTimeFormat& format) {
    const auto format_specifier = format_str.GetString();
    const auto error =
      StrTimeFormat::ParseFormatSpecifier(format_specifier, format);
    if (!error.empty()) {
      throw InvalidInputException("Failed to parse format specifier %s: %s",
                                  format_specifier, error);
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
    const auto tz_name = info.tz_setting.c_str();

    if (fmt_arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      // Common case of constant part.
      if (ConstantVector::IsNull(fmt_arg)) {
        throw InternalException("ICUStrfTime called with constant NULL format");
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
    auto& cast_data = downCast<CastData>(*parameters.cast_data);
    auto& info = downCast<BindData>(*cast_data.info);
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
      throw InternalException(
        "Missing context for TIMESTAMPTZ to VARCHAR cast.");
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
        throw InternalException("Unexpected TIMESTAMPTZ type to VARCHAR cast.");
    }
  }

  static void AddCasts(BuiltinFunctions& loader) {
    loader.AddCastFunction(LogicalType::TIMESTAMP_TZ, LogicalType::VARCHAR,
                           BindCastToVarchar);
    loader.AddCastFunction(LogicalType::TIMESTAMP_TZ_NS, LogicalType::VARCHAR,
                           BindCastToVarchar);
  }
};

static std::atomic<uint64_t> next_zone_id{1};

TimestampTzZone::TimestampTzZone(std::shared_ptr<const ZoneLUT> lut_p,
                                 std::shared_ptr<const TimeZone> time_zone_p,
                                 std::shared_ptr<const Calendar> calendar_p)
  : lut(std::move(lut_p)),
    time_zone(std::move(time_zone_p)),
    calendar(std::move(calendar_p)),
    id(next_zone_id.fetch_add(1, std::memory_order_relaxed)) {}

TimestampTzZone::~TimestampTzZone() = default;

std::shared_ptr<const TimestampTzZone> TimestampTzZone::ForTimeZone(
  const TimeZone& time_zone) {
  auto lut = ZoneLUT::Get(time_zone);
  if (lut && lut->HasFixedOffset() && lut->FixedOffset() == 0) {
    return nullptr;
  }
  return std::make_shared<TimestampTzZone>(
    std::move(lut), std::shared_ptr<const TimeZone>(time_zone.Copy()), nullptr);
}

std::shared_ptr<const TimestampTzZone> TimestampTzZone::ForCalendar(
  const Calendar& calendar) {
  const auto& time_zone = calendar.GetTimeZone();
  if (strcmp(calendar.GetType(), "gregorian") == 0) {
    return ForTimeZone(time_zone);
  }
  return std::make_shared<TimestampTzZone>(
    ZoneLUT::Get(time_zone), std::shared_ptr<const TimeZone>(time_zone.Copy()),
    std::shared_ptr<const Calendar>(calendar.Copy()));
}

std::shared_ptr<const TimestampTzZone> TimestampTzZone::WithoutTable(
  const Calendar& calendar) {
  const bool gregorian = strcmp(calendar.GetType(), "gregorian") == 0;
  return std::make_shared<TimestampTzZone>(
    nullptr, std::shared_ptr<const TimeZone>(calendar.GetTimeZone().Copy()),
    gregorian ? nullptr : std::shared_ptr<const Calendar>(calendar.Copy()));
}

std::shared_ptr<const TimestampTzZone> TimestampTzZone::ForContext(
  ClientContext& context) {
  return ICUDateFunc::BindData(context).zone;
}

int32_t TimestampTzZone::LocalFields(timestamp_tz_t instant,
                                     TimestampComponents& fields) const {
  struct ThreadCalendar {
    uint64_t zone = 0;
    CalendarPtr calendar;
  };
  thread_local ThreadCalendar local;
  if (local.zone != id) {
    local.calendar = calendar->Copy();
    local.zone = id;
  }
  auto cal = local.calendar.get();
  fields = ICUHelpers::GetComponents(instant, cal);
  return (ICUDateFunc::ExtractField(cal, CAL_ZONE_OFFSET) +
          ICUDateFunc::ExtractField(cal, CAL_DST_OFFSET)) /
         Interval::MSECS_PER_SEC;
}

int64_t TimestampTzZone::OffsetMicros(int64_t instant) const {
  int32_t raw = 0;
  int32_t dst = 0;
  time_zone->GetOffset(DateTrunc::FloorDiv(instant, Interval::MICROS_PER_MSEC),
                       raw, dst);
  return int64_t(raw + dst) * Interval::MICROS_PER_MSEC;
}

bool TimestampTzZone::TryResolveMidnight(int64_t local_day,
                                         int64_t& instant) const {
  int32_t raw = 0;
  int32_t dst = 0;
  int64_t midnight = 0;
  if (!TryMultiplyOperator::Operation(local_day, Interval::MICROS_PER_DAY,
                                      midnight)) {
    return false;
  }
  time_zone->GetOffsetFromLocal(midnight / Interval::MICROS_PER_MSEC,
                                LocalOption::FORMER, LocalOption::LATTER, raw,
                                dst);
  return TrySubtractOperator::Operation(
           midnight, int64_t(raw + dst) * Interval::MICROS_PER_MSEC, instant) &&
         timestamp_tz_t(instant).IsFinite();
}

void RegisterICUStrptimeFunctions(BuiltinFunctions& loader) {
  ICUStrptime::AddBinaryTimestampFunction("strptime", loader);
  ICUStrptime::AddBinaryTimestampFunction("try_strptime", loader);

  ICUStrftime::AddBinaryTimestampFunction("strftime", loader);

  // Add string casts
  ICUStrptime::AddCasts(loader);
  ICUStrftime::AddCasts(loader);
}

}  // namespace duckdb
