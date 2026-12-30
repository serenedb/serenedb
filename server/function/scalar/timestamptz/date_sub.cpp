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

#include "server/function/scalar/timestamptz/date_sub.hpp"

#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/date/date_part_reader.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/zoned_date_functions.hpp"
#include "server/function/scalar/timestamptz/zoned_timestamp.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct ICUCalendarSub : public ICUDateFunc {
  using Shared = ZonedDateSub;

  static int64_t SubtractDay(Calendar* calendar, timestamp_tz_t start_date,
                             timestamp_tz_t end_date) {
    SetTime(calendar, start_date);
    return SubtractField(calendar, CAL_DATE, end_date);
  }

  static int64_t SubtractMonth(Calendar* calendar, timestamp_tz_t start_date,
                               timestamp_tz_t end_date) {
    SetTime(calendar, start_date);
    return SubtractField(calendar, CAL_MONTH, end_date);
  }

  static int64_t SubtractQuarter(Calendar* calendar, timestamp_tz_t start_date,
                                 timestamp_tz_t end_date) {
    // No ICU part for this, so do it manually.
    // This will not work for lunar calendars!
    return SubtractMonth(calendar, start_date, end_date) / 3;
  }

  static int64_t SubtractYear(Calendar* calendar, timestamp_tz_t start_date,
                              timestamp_tz_t end_date) {
    SetTime(calendar, start_date);
    return SubtractField(calendar, CAL_YEAR, end_date);
  }

  static int64_t SubtractISOYear(Calendar* calendar, timestamp_tz_t start_date,
                                 timestamp_tz_t end_date) {
    calendar->SetFirstDayOfWeek(CAL_MONDAY);
    calendar->SetMinimalDaysInFirstWeek(4);
    SetTime(calendar, start_date);
    return SubtractField(calendar, CAL_YEAR_WOY, end_date);
  }

  static int64_t SubtractDecade(Calendar* calendar, timestamp_tz_t start_date,
                                timestamp_tz_t end_date) {
    // No ICU part for this, so do it manually.
    return SubtractYear(calendar, start_date, end_date) / 10;
  }

  static int64_t SubtractCentury(Calendar* calendar, timestamp_tz_t start_date,
                                 timestamp_tz_t end_date) {
    // No ICU part for this, so do it manually.
    return SubtractYear(calendar, start_date, end_date) / 100;
  }

  static int64_t SubtractMillenium(Calendar* calendar,
                                   timestamp_tz_t start_date,
                                   timestamp_tz_t end_date) {
    // No ICU part for this, so do it manually.
    return SubtractYear(calendar, start_date, end_date) / 1000;
  }

  static int64_t SubtractEra(Calendar* calendar, timestamp_tz_t start_date,
                             timestamp_tz_t end_date) {
    SetTime(calendar, start_date);
    return SubtractField(calendar, CAL_ERA, end_date);
  }

  static int64_t Count(const TimestampTzZone*, Calendar* calendar,
                       DatePartSpecifier part, timestamp_tz_t start_date,
                       timestamp_tz_t end_date) {
    return SubtractFactory(part)(calendar, start_date, end_date);
  }
};

ICUDateFunc::part_sub_t ICUDateFunc::SubtractFactory(DatePartSpecifier type) {
  switch (type) {
    case DatePartSpecifier::MILLENNIUM:
      return ICUCalendarSub::SubtractMillenium;
    case DatePartSpecifier::CENTURY:
      return ICUCalendarSub::SubtractCentury;
    case DatePartSpecifier::DECADE:
      return ICUCalendarSub::SubtractDecade;
    case DatePartSpecifier::YEAR:
      return ICUCalendarSub::SubtractYear;
    case DatePartSpecifier::QUARTER:
      return ICUCalendarSub::SubtractQuarter;
    case DatePartSpecifier::MONTH:
      return ICUCalendarSub::SubtractMonth;
    case DatePartSpecifier::ISOYEAR:
      return ICUCalendarSub::SubtractISOYear;
    case DatePartSpecifier::DAY:
      return ICUCalendarSub::SubtractDay;
    case DatePartSpecifier::ERA:
      return ICUCalendarSub::SubtractEra;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported ICU subtraction part"));
  }
}

// MS-SQL differences can be computed using ICU by truncating both arguments
// to the desired part precision and then applying ICU subtraction/difference
struct ICUCalendarDiff : public ICUDateFunc {
  using Shared = ZonedDateDiff;

  static int64_t Era(Calendar* calendar, timestamp_tz_t date) {
    SetTime(calendar, date);
    return ExtractField(calendar, CAL_ERA);
  }

  static int64_t Count(const TimestampTzZone* zone, Calendar* calendar,
                       DatePartSpecifier part, timestamp_tz_t start_date,
                       timestamp_tz_t end_date) {
    if (part == DatePartSpecifier::ERA) {
      return Era(calendar, end_date) - Era(calendar, start_date);
    }
    // Truncate the two arguments. This is safe because we will stay in range
    const auto start = Truncate(zone, calendar, part, start_date);
    const auto end = Truncate(zone, calendar, part, end_date);
    return SubtractFactory(part)(calendar, start, end);
  }
};

template<typename COUNTER>
struct ICUDateCount : public ICUDateFunc {
  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input) {
    auto& bound_function = input.GetBoundFunction();
    auto info = std::make_unique<BindData>(input.GetClientContext());
    const auto part_value = input.TryGetConstant(0);
    DatePartSpecifier part;
    if (!part_value || part_value->IsNull() ||
        !TryGetDatePartSpecifier(StringValue::Get(*part_value), part) ||
        IsCalendarUnit(info->zone.get(), part)) {
      bound_function.DropArgProperties();
      return info;
    }
    const auto type = bound_function.GetArguments()[1].id();
    bound_function.SetFunctionCallback(COUNTER::Shared::Function(type));
    const auto statistics = DateTrunc::CoversMinutes(part)
                              ? COUNTER::Shared::Statistics(part, type)
                              : nullptr;
    if (statistics) {
      bound_function.DropArgProperties();
      bound_function.SetStatisticsCallback(statistics);
    }
    return info;
  }

  template<typename T>
  static void Function(DataChunk& args, ExpressionState& state,
                       Vector& result) {
    D_ASSERT(args.ColumnCount() == 3);
    const auto& info = downCast<BindData>(
      *downCast<BoundFunctionExpression>(state.expr).BindInfo());
    const auto* zone = info.zone.get();
    CalendarPtr calendar(info.calendar->Copy());
    DatePartReader parts;
    TernaryExecutor::Execute<string_t, T, T, int64_t>(
      args.data[0], args.data[1], args.data[2], result,
      [&](string_t specifier, T start_date,
          T end_date) -> std::optional<int64_t> {
        if (!start_date.IsFinite() || !end_date.IsFinite()) {
          return std::nullopt;
        }
        const auto part = parts.Read(specifier);
        const auto start = ZonedTimestamp::Instant(start_date);
        const auto end = ZonedTimestamp::Instant(end_date);
        if (IsCalendarUnit(zone, part)) {
          return COUNTER::Count(zone, calendar.get(), part, start, end);
        }
        return COUNTER::Shared::Count(part, start, end, zone);
      });
  }

  template<typename T>
  static ScalarFunction GetFunction(const LogicalTypeId& type) {
    ScalarFunction fun({}, LogicalType::BIGINT, Function<T>, Bind);
    fun.GetSignature()
      .AddParameter("part", LogicalType::VARCHAR)
      .AddParameter("startdate", type)
      .AddParameter("enddate", type);
    return fun;
  }

  static void AddFunctions(const Identifier& name, BuiltinFunctions& loader,
                           std::string_view alias_of = {}) {
    ScalarFunctionSet set{name};
    set.AddFunction(GetFunction<timestamp_tz_t>(LogicalType::TIMESTAMP_TZ));
    if constexpr (std::is_same_v<COUNTER, ICUCalendarDiff>) {
      set.AddFunction(
        GetFunction<timestamp_tz_ns_t>(LogicalType::TIMESTAMP_TZ_NS));
    }
    // throws for unrecognized part specifiers and for dates that overflow the
    // timestamp range
    set.SetFallible();
    set.SetArgProperties(1, ArgProperties().NonIncreasing());
    set.SetArgProperties(2, ArgProperties().NonDecreasing());
    loader.AddFunction(set, alias_of);
  }
};

void RegisterICUDateSubFunctions(BuiltinFunctions& loader) {
  ICUDateCount<ICUCalendarSub>::AddFunctions("date_sub", loader);
  ICUDateCount<ICUCalendarSub>::AddFunctions("datesub", loader, "date_sub");

  ICUDateCount<ICUCalendarDiff>::AddFunctions("date_diff", loader);
  ICUDateCount<ICUCalendarDiff>::AddFunctions("datediff", loader, "date_diff");
}

}  // namespace duckdb
