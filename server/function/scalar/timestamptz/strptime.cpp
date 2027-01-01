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

#include <array>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/civil.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/timestamp_tz_zone.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
<<<<<<< HEAD
=======
#include "iresearch/vector/executor/binary.hpp"
>>>>>>> origin/main
#include "iresearch/vector/executor/unary.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/values/text.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/date/civil_read.hpp"
#include "server/function/scalar/date/civil_write.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/function/scalar/date/strftime_writer.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
<<<<<<< HEAD
#include "server/function/scalar/timestamptz/zone_casts.hpp"
=======
#include "server/function/scalar/timestamptz/zoned_timestamp.hpp"
>>>>>>> origin/main
#include "server/planner/expression/function.hpp"

namespace duckdb {

namespace civil = irs::civil;

struct ICUStrptime : public ICUDateFunc {
  using ParseResult = StrpTimeFormat::ParseResult;

  struct ICUStrptimeBindData : public BindData {
    ICUStrptimeBindData(ClientContext& context,
                        std::vector<StrpTimeFormat> formats_p)
      : BindData(context), formats(std::move(formats_p)) {}
    ICUStrptimeBindData(const ICUStrptimeBindData& other) = default;

    std::vector<StrpTimeFormat> formats;

    bool Equals(const FunctionData& other) const final {
      return formats == downCast<ICUStrptimeBindData>(other).formats;
    }
    std::unique_ptr<FunctionData> Copy() const final {
      return std::make_unique<ICUStrptimeBindData>(*this);
    }
  };

  static bool TryResolve(CalendarCacheState::CacheEntry& entry,
                         const ParseResult& parsed,
                         const StrpTimeFormat& format, int32_t micros,
                         timestamp_tz_t& result) {
    const auto& [year, month, day, hour, minute, second, nanos, offset] =
      parsed.data;
    // This overrides the TZ setting, so only use it if an offset was parsed.
    const bool has_offset =
      format.HasFormatSpecifier(StrTimeSpecifier::UTC_OFFSET);
    const auto* const zone = entry.zone.get();
    if (zone && !zone->Gregorian()) {
      const TimestampComponents local{
        .year = year,  // strptime doesn't understand eras
        .month = month,
        .day = day,
        .hour = hour,
        .minute = minute,
        .second = second,
        .microsecond = micros,
        .nanosecond = 0,
      };
      auto* const calendar = entry.calendar->GetCalendar();
      const auto rest = SetComponents(calendar, local);
      if (has_offset) {
        calendar->Set(CAL_ZONE_OFFSET,
                      offset * int32_t(Interval::MSECS_PER_SEC));
        calendar->Set(CAL_DST_OFFSET, 0);
      }
      return TryGetTime(calendar, rest, result);
    }
    timestamp_t local;
    if (!Timestamp::TryFromDatetime(
          date_t(CivilToDays(year, month, day)),
          Time::FromTime(hour, minute, second - offset, micros), local)) {
      return false;
    }
    if (has_offset) {
      result = timestamp_tz_t(local);
      return true;
    }
    return TryFromNaive(zone, local, result);
  }

  template<typename T>
  static bool TryGetInstant(CalendarCacheState::CacheEntry& entry,
                            const ParseResult& parsed,
                            const StrpTimeFormat& format, T& result) {
    if constexpr (std::is_same_v<T, timestamp_tz_ns_t>) {
      constexpr auto NANOS_PER_MICRO = int32_t(Interval::NANOS_PER_MICRO);
      timestamp_tz_t micros;
      timestamp_ns_t nanos;
      if (!TryResolve(entry, parsed, format, parsed.data[6] / NANOS_PER_MICRO,
                      micros) ||
          !Timestamp::TryFromTimestampNanos(
            timestamp_t(micros), parsed.data[6] % NANOS_PER_MICRO, nanos)) {
        return false;
      }
      result = T(nanos);
      return true;
    } else {
      return TryResolve(entry, parsed, format, parsed.GetMicros(), result);
    }
  }

  template<typename T>
  static T ParseOne(CalendarCacheState& cache, string_t input,
                    std::span<const StrpTimeFormat> formats) {
    ParseResult parsed;
    for (auto& format : formats) {
      if (!format.Parse(input, parsed)) {
        continue;
      }
      if (parsed.is_special) {
        return T(parsed.ToTimestamp().value);
      }
      T result;
      if (!TryGetInstant(cache.CheckKnown(cache.ZoneOfText(parsed.tz)), parsed,
                         format, result)) {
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

  template<typename T, typename ReadRow>
  static void Read(const ICUStrptimeBindData& info, const Vector& source,
                   Vector& result, ReadRow&& read_row) {
    if constexpr (std::is_same_v<T, timestamp_tz_t>) {
      const auto& plans = info.formats[0].Plans();
      if (info.IsGregorian() && !plans.Empty()) {
        civil::ReadVector<T>(
          source, source.size(), result, plans,
          [&](const string_t& input, idx_t) { return read_row(input); },
          [&](std::span<int64_t> walls) {
            if (info.zone) {
              info.zone->ToInstants(walls);
            }
          });
        return;
      }
    }
    UnaryExecutor::Execute<string_t, T>(source, result, read_row);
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
    Read<T>(info, str_arg, result, [&](string_t input) {
      return ParseOne<T>(cache, input, info.formats);
    });
  }

  template<typename T>
  static std::optional<T> TryParseOne(CalendarCacheState& cache, string_t input,
                                      std::span<const StrpTimeFormat> formats) {
    ParseResult parsed;
    for (auto& format : formats) {
      if (!format.Parse(input, parsed)) {
        continue;
      }
      if (parsed.is_special) {
        return T(parsed.ToTimestamp().value);
      }
      T result;
      auto& entry = cache.ZoneOfText(parsed.tz);
      if (entry.calendar && TryGetInstant(entry, parsed, format, result)) {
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
      Read<T>(info, str_arg, result, [&](string_t input) {
        return TryParseOne<T>(cache, input, info.formats);
      });
    }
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
      const auto* const lut = cache.GetBaseLUT();
      timestamp_tz_t instant;
      if (!tz.GetSize() && lut && ICUZoneCasts::Try(*lut, us, instant)) {
        return instant;
      }
      // Convert parts to a TZ (default or parsed) if no offset was provided
      auto& zone = cache.ZoneOfText(tz);
      if (!zone.calendar) {
        HandleCastError::AssignError(zone.error, parameters,
                                     ERRCODE_INVALID_PARAMETER_VALUE);
        return std::nullopt;
      }

      // Now get the parts in the given time zone
      timestamp_tz_t result;
      if (!TryFromNaive(zone, us, result)) {
        HandleCastError::AssignError(INSTANT_OUT_OF_RANGE, parameters,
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

std::unique_ptr<FunctionData> BindZonedStrptime(
  BindScalarFunctionInput& input, std::vector<StrpTimeFormat> formats,
  bool has_nanos) {
  auto& bound_function = input.GetBoundFunction();
  const bool is_try = bound_function.GetName() == "try_strptime";
  if (has_nanos) {
    bound_function.SetReturnType(LogicalType::TIMESTAMP_TZ_NS);
    bound_function.SetFunctionCallback(
      is_try ? ICUStrptime::TryParse<timestamp_tz_ns_t>
             : ICUStrptime::Parse<timestamp_tz_ns_t>);
  } else {
    bound_function.SetReturnType(LogicalType::TIMESTAMP_TZ);
    bound_function.SetFunctionCallback(is_try
                                         ? ICUStrptime::TryParse<timestamp_tz_t>
                                         : ICUStrptime::Parse<timestamp_tz_t>);
  }
  bound_function.SetInitStateCallback(ICUStrptime::InitCalendarCache);
  return std::make_unique<ICUStrptime::ICUStrptimeBindData>(
    input.GetClientContext(), std::move(formats));
}

namespace {

template<typename T, typename Read>
bool TryReadText(ICUDateFunc::CalendarCacheState& calendars, string_t text,
                 const StrpTimeFormat& format, CastParameters& parameters,
                 T& result, Read&& read) {
  std::optional<T> value;
  if (!format.Empty()) {
    value = ICUStrptime::TryParseOne<T>(calendars, text, {&format, 1});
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
    _calendars, text, format, _parameters, result,
    [](auto& calendars, string_t input, CastParameters& parameters) {
      return ICUStrptime::VarcharToTimestampTZUS(calendars, input, parameters);
    });
}

bool TimestampTzReader::TryRead(string_t text, const StrpTimeFormat& format,
                                timestamp_tz_ns_t& result) {
  return TryReadText(
    _calendars, text, format, _parameters, result,
    [](auto& calendars, string_t input, CastParameters& parameters) {
      return ICUStrptime::VarcharToTimestampTZNS(calendars, input, parameters);
    });
}

<<<<<<< HEAD
struct ICUToVarchar : public ICUDateFunc {
=======
struct ICUStrftime : public ICUDateFunc {
  struct ParsedFormat {
    ParsedFormat(std::string_view text, std::string_view tz_name) {
      StrTimeFormat::ParseOrThrow(text, format);
      has_offset = format.HasFormatSpecifier(StrTimeSpecifier::UTC_OFFSET);
      has_plan = PlanFor(0, tz_name);
    }

    const civil::WritePlan* PlanFor(int64_t offset, std::string_view tz_name) {
      return plans.Get(has_offset ? offset : 0, [&] {
        return format.MakePlan(
          UnsafeNumericCast<int32_t>(offset / Interval::MICROS_PER_SEC),
          tz_name);
      });
    }

    StrfTimeFormat format;
    civil::PlansByOffset plans;
    bool has_offset;
    bool has_plan;
  };

  struct State : public FunctionLocalState {
    explicit State(const BindData& info)
      : calendar(info.IsGregorian() ? nullptr : info.calendar->Copy()) {
      const auto offset = TimeZone::FixedOffset(info.tz_setting);
      tz_name = offset ? absl::StrCat("GMT", Time::UTCOffsetText(*offset))
                       : info.tz_setting;
    }

    ParsedFormat& Parse(std::string_view text) {
      if (!parsed || parsed->format.format_specifier != text) {
        parsed.emplace(text, tz_name);
      }
      return *parsed;
    }

    CalendarPtr calendar;
    std::string tz_name;
    std::optional<ParsedFormat> parsed;
  };

  static std::unique_ptr<FunctionLocalState> InitState(
    ExpressionState&, const BoundFunctionExpression&, FunctionData* bind_data) {
    return std::make_unique<State>(downCast<BindData>(*bind_data));
  }

  template<typename T>
  static string_t Operation(const TimestampTzZone* zone, const State& state,
                            T input, const StrfTimeFormat& format,
                            StringHeap& heap) {
    if (state.calendar) {
      return Operation(state.calendar.get(), input, state.tz_name, format,
                       heap);
    }
    const auto micros = DateTrunc::ToMicros(input);
    const ZonedTimestamp local(micros, zone);
    return format.FormatRow(
      local.date, local.time,
      UnsafeNumericCast<int32_t>(
        input.value - micros.value * (T::PRECISION / Interval::MICROS_PER_SEC)),
      UnsafeNumericCast<int32_t>(local.offset / Interval::MICROS_PER_SEC),
      state.tz_name, heap);
  }

  template<typename T>
  static string_t Operation(Calendar* calendar, T input,
                            std::string_view tz_name,
                            const StrfTimeFormat& format, StringHeap& heap) {
    // Get the parts in the given time zone
    const uint64_t nanos = [&] {
      if constexpr (std::is_same_v<T, timestamp_tz_ns_t>) {
        return SetTimeNS(calendar, input);
      } else {
        return SetTime(calendar, input) * Interval::NANOS_PER_MICRO;
      }
    }();

    StrfTimeParts parts;
    parts.year = ExtractField(
      calendar, CAL_EXTENDED_YEAR);  // strftime doesn't understand eras.
    parts.month = ExtractField(calendar, CAL_MONTH) + 1;
    parts.day = ExtractField(calendar, CAL_DATE);
    parts.hour = ExtractField(calendar, CAL_HOUR_OF_DAY);
    parts.minute = ExtractField(calendar, CAL_MINUTE);
    parts.second = ExtractField(calendar, CAL_SECOND);
    parts.nanos = UnsafeNumericCast<int32_t>(
      ExtractField(calendar, CAL_MILLISECOND) * Interval::NANOS_PER_MSEC +
      nanos);
    parts.utc_offset = (ExtractField(calendar, CAL_ZONE_OFFSET) +
                        ExtractField(calendar, CAL_DST_OFFSET)) /
                       Interval::MSECS_PER_SEC;
    parts.iso_weekday = (ExtractField(calendar, CAL_DAY_OF_WEEK) + 5) % 7 + 1;
    parts.day_of_year = ExtractField(calendar, CAL_DAY_OF_YEAR);
    parts.iso_week = ExtractISOField(calendar, CAL_WEEK_OF_YEAR);
    parts.iso_year = ExtractISOField(calendar, CAL_YEAR_WOY);
    return format.FormatRow(parts, tz_name, heap);
  }

  template<typename T, bool FORMAT_FIRST>
  static void ICUStrftimeFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
    D_ASSERT(args.ColumnCount() == 2);
    const auto& src_arg = args.data[FORMAT_FIRST];
    const auto& fmt_arg = args.data[!FORMAT_FIRST];

    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    const auto* const zone =
      downCast<BindData>(*func_expr.BindInfo()).zone.get();
    auto& local =
      downCast<State>(*ExecuteFunctionState::GetFunctionState(state));
    auto& heap = StringVector::GetStringHeap(result);

    if (fmt_arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      // Common case of constant part.
      if (ConstantVector::IsNull(fmt_arg)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("ICUStrfTime called with constant NULL format"));
      }
      auto& parsed =
        local.Parse(ConstantVector::GetData<string_t>(fmt_arg)->AsView());
      const auto write_row = [&](T input) {
        if (input.IsFinite()) {
          return Operation(zone, local, input, parsed.format, heap);
        } else {
          return heap.AddString(Date::ToInfinity(input));
        }
      };
      if (local.calendar || !parsed.has_plan) {
        UnaryExecutor::Execute<T, string_t>(src_arg, result, write_row);
        return;
      }
      std::array<int64_t, civil::kMaxRows> offsets{};
      civil::WriteVector<T>(
        src_arg, args.size(), result,
        [&](civil::RowWriter& writer, const T* values, size_t rows,
            string_t* texts) {
          const bool one_offset =
            !zone ||
            zone->ToLocal({writer.micros.data(), rows}, offsets.data());
          const auto write = [&](std::span<const uint16_t> group) {
            writer.WriteGroup(
              parsed.PlanFor(offsets[group.front()], local.tz_name), rows,
              group, texts, [&](size_t row) { return write_row(values[row]); });
          };
          if (one_offset || !parsed.has_offset) {
            write(std::span{civil::kAllRows}.first(rows));
            return;
          }
          auto rest = civil::kAllRows;
          civil::ForEachGroup(
            std::span{rest}.first(rows),
            [&](size_t a, size_t b) { return offsets[a] == offsets[b]; },
            write);
        });
    } else {
      irs::containers::NodeHashMap<std::string, StrfTimeFormat> formats;
      string_t last_text;
      optional_ptr<const StrfTimeFormat> last_format;
      BinaryExecutor::Execute<T, string_t, string_t>(
        src_arg, fmt_arg, result, [&](T input, string_t text) {
          if (!input.IsFinite()) {
            return heap.AddString(Date::ToInfinity(input));
          }
          if (!last_format || text != last_text) {
            const auto [entry, added] = formats.try_emplace(text.AsView());
            if (added) {
              StrTimeFormat::ParseOrThrow(entry->first, entry->second);
            }
            last_text = text;
            last_format = &entry->second;
          }
          return Operation(zone, local, input, *last_format, heap);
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
    value_first.SetInitStateCallback(InitState);
    value_first.SetBucketRewriteCallback(ICUStrfTimeBucketRewrite);
    set.AddFunction(std::move(value_first));
    ScalarFunction format_first({}, LogicalType::VARCHAR,
                                ICUStrftimeFunction<T, true>, Bind);
    format_first.GetSignature()
      .AddParameter("format", LogicalType::VARCHAR)
      .AddParameter("data", type);
    format_first.SetInitStateCallback(InitState);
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

>>>>>>> origin/main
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
<<<<<<< HEAD
  ICUStrptime::AddBinaryTimestampFunction("strptime", loader);
  ICUStrptime::AddBinaryTimestampFunction("try_strptime", loader);

  loader.AddFunction(ZonedStrftimeFunctions());
=======
  ICUStrftime::AddBinaryTimestampFunction("strftime", loader);
>>>>>>> origin/main

  // Add string casts
  ICUStrptime::AddCasts(loader);
  ICUToVarchar::AddCasts(loader);
}

}  // namespace duckdb
