////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/function/scalar/date/strftime_writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <cstdint>
#include <cstdlib>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"
#include "iresearch/utils/icu/datetime/tz_calendar.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar/date/civil_format.hpp"
#include "server/function/scalar/date/date_bucket_rewrite.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/function/scalar/timestamptz/bucket.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

namespace civil = irs::civil;

struct LocalTime {
  TimestampComponents parts{};
  date_t day;
  int32_t offset = 0;
  std::string_view zone;
  Calendar* calendar = nullptr;
};

int32_t WeekdayOf(const LocalTime& local) {
  return Date::ExtractISODayOfTheWeek(local.day);
}

int32_t DayOfYear(const LocalTime& local) {
  return local.calendar
           ? ICUHelpers::ExtractField(local.calendar, CAL_DAY_OF_YEAR)
           : Date::ExtractDayOfTheYear(local.day);
}

int32_t IsoYear(const LocalTime& local) {
  return local.calendar ? ICUHelpers::ExtractField(local.calendar, CAL_YEAR_WOY)
                        : Date::ExtractISOYearNumber(local.day);
}

int32_t IsoWeek(const LocalTime& local) {
  return local.calendar
           ? ICUHelpers::ExtractField(local.calendar, CAL_WEEK_OF_YEAR)
           : Date::ExtractISOWeekNumber(local.day);
}

template<typename T>
constexpr int64_t kUnitsPerMicro =
  std::is_same_v<T, timestamp_ns_t> || std::is_same_v<T, timestamp_tz_ns_t>
    ? Interval::NANOS_PER_MICRO
    : 1;

template<typename T>
LocalTime ToLocalTime(const T& value, int64_t offset, std::string_view zone,
                      Calendar* calendar) {
  LocalTime local{.zone = zone, .calendar = calendar};
  auto& parts = local.parts;
  if constexpr (std::is_same_v<T, date_t>) {
    local.day = value;
    Date::Convert(local.day, parts.year, parts.month, parts.day);
  } else {
    constexpr auto kUnits = kUnitsPerMicro<T>;
    if (calendar) {
      parts = ICUHelpers::GetComponents(
        timestamp_tz_t{DateTrunc::FloorDiv(value.value, kUnits)}, calendar);
      offset = Interval::MICROS_PER_MSEC *
               (ICUHelpers::ExtractField(calendar, CAL_ZONE_OFFSET) +
                ICUHelpers::ExtractField(calendar, CAL_DST_OFFSET));
    }
    int64_t days = 0;
    int64_t time = 0;
    SplitCivilDays<CIVIL_MICROS_PER_DAY * kUnits>(value.value, offset * kUnits,
                                                  days, time);
    local.day = date_t{static_cast<int32_t>(days)};
    if (!calendar) {
      Date::Convert(local.day, parts.year, parts.month, parts.day);
      Time::Convert(dtime_t{time / kUnits}, parts.hour, parts.minute,
                    parts.second, parts.microsecond);
    }
    parts.nanosecond = static_cast<int16_t>(time % kUnits);
  }
  local.offset = static_cast<int32_t>(offset / Interval::MICROS_PER_SEC);
  return local;
}

char* WriteSpecifier(StrTimeSpecifier specifier, const LocalTime& local,
                     char* out) {
  const auto& parts = local.parts;
  const auto text = [&](std::string_view value) {
    return absl::c_copy(value, out);
  };
  const auto number = [&](int64_t value, int32_t width = 0) {
    return civil::WriteNumber(out, value, width);
  };
  const auto year = [&](int32_t value) {
    return number(value, value < 0 ? 0 : 4);
  };
  const auto week = [&](int32_t days_into_week) {
    return number((DayOfYear(local) + 6 - days_into_week) / 7, 2);
  };
  const auto hour12 = [&](int32_t width) {
    return number(parts.hour % 12 == 0 ? 12 : parts.hour % 12, width);
  };
  const auto short_year = [&](int32_t width) {
    return number(std::abs(parts.year % 100), width);
  };
  using enum StrTimeSpecifier;
  switch (specifier) {
    case ABBREVIATED_WEEKDAY_NAME:
      return text(Date::DAY_NAMES_ABBREVIATED[WeekdayOf(local) % 7].AsView());
    case FULL_WEEKDAY_NAME:
      return text(Date::DAY_NAMES[WeekdayOf(local) % 7].AsView());
    case WEEKDAY_DECIMAL:
      return number(WeekdayOf(local) % 7);
    case WEEKDAY_ISO:
      return number(WeekdayOf(local));
    case DAY_OF_MONTH_PADDED:
      return number(parts.day, 2);
    case DAY_OF_MONTH:
      return number(parts.day);
    case ABBREVIATED_MONTH_NAME:
      return text(Date::MONTH_NAMES_ABBREVIATED[parts.month - 1].AsView());
    case FULL_MONTH_NAME:
      return text(Date::MONTH_NAMES[parts.month - 1].AsView());
    case MONTH_DECIMAL_PADDED:
      return number(parts.month, 2);
    case MONTH_DECIMAL:
      return number(parts.month);
    case YEAR_WITHOUT_CENTURY_PADDED:
      return short_year(2);
    case YEAR_WITHOUT_CENTURY:
      return short_year(0);
    case YEAR_DECIMAL:
      return year(parts.year);
    case YEAR_ISO:
      return year(IsoYear(local));
    case HOUR_24_PADDED:
      return number(parts.hour, 2);
    case HOUR_24_DECIMAL:
      return number(parts.hour);
    case HOUR_12_PADDED:
      return hour12(2);
    case HOUR_12_DECIMAL:
      return hour12(0);
    case AM_PM:
      return text(parts.hour >= 12 ? "PM" : "AM");
    case MINUTE_PADDED:
      return number(parts.minute, 2);
    case MINUTE_DECIMAL:
      return number(parts.minute);
    case SECOND_PADDED:
      return number(parts.second, 2);
    case SECOND_DECIMAL:
      return number(parts.second);
    case MILLISECOND_PADDED:
      return number(parts.microsecond / 1000, 3);
    case MICROSECOND_PADDED:
      return number(parts.microsecond, 6);
    case NANOSECOND_PADDED:
      return number(int64_t{parts.microsecond} * 1000 + parts.nanosecond, 9);
    case UTC_OFFSET:
      return out + Time::WriteUTCOffset(local.offset, out);
    case TZ_NAME:
      return text(local.zone);
    case DAY_OF_YEAR_PADDED:
      return number(DayOfYear(local), 3);
    case DAY_OF_YEAR_DECIMAL:
      return number(DayOfYear(local));
    case WEEK_NUMBER_PADDED_SUN_FIRST:
      return week(WeekdayOf(local) % 7);
    case WEEK_NUMBER_PADDED_MON_FIRST:
      return week(WeekdayOf(local) - 1);
    case WEEK_NUMBER_ISO:
      return number(IsoWeek(local), 2);
    case LOCALE_APPROPRIATE_DATE_AND_TIME:
    case LOCALE_APPROPRIATE_DATE:
    case LOCALE_APPROPRIATE_TIME:
      break;
  }
  SDB_UNREACHABLE();
}

std::optional<civil::DigitRun> DigitsOf(StrTimeSpecifier specifier) {
  using enum StrTimeSpecifier;
  using enum civil::Word;
  switch (specifier) {
    case YEAR_DECIMAL:
      return civil::kFullYear;
    case YEAR_WITHOUT_CENTURY_PADDED:
      return civil::kShortYear;
    case MONTH_DECIMAL_PADDED:
      return civil::kMonth;
    case DAY_OF_MONTH_PADDED:
      return civil::kDayOfMonth;
    case HOUR_24_PADDED:
      return civil::kHour;
    case MINUTE_PADDED:
      return civil::kMinute;
    case SECOND_PADDED:
      return civil::kSecond;
    case HOUR_12_PADDED:
      return civil::DigitRun{kClock, 6, 2};
    case MILLISECOND_PADDED:
      return civil::DigitRun{kFraction, 0, 3};
    case MICROSECOND_PADDED:
    case NANOSECOND_PADDED:
      return civil::DigitRun{kFraction, 0, 6};
    case DAY_OF_YEAR_PADDED:
      return civil::DigitRun{kDay, 1, 3};
    case WEEKDAY_ISO:
      return civil::DigitRun{kDay, 5, 1};
    case WEEK_NUMBER_PADDED_SUN_FIRST:
      return civil::DigitRun{kYearDay, 4, 2};
    case WEEK_NUMBER_PADDED_MON_FIRST:
      return civil::DigitRun{kYearDay, 6, 2};
    case YEAR_ISO:
      return civil::DigitRun{kWeek, 0, 4};
    case WEEK_NUMBER_ISO:
      return civil::DigitRun{kWeek, 4, 2};
    default:
      return std::nullopt;
  }
}

std::optional<civil::PartValues> ValuesOf(StrTimeSpecifier specifier) {
  using enum StrTimeSpecifier;
  using enum civil::Word;
  switch (specifier) {
    case ABBREVIATED_WEEKDAY_NAME:
    case FULL_WEEKDAY_NAME:
    case WEEKDAY_DECIMAL:
      return civil::PartValues{kDay, 2, 1, 7};
    case YEAR_WITHOUT_CENTURY:
      return civil::PartValues{kDate, 1, 0, 99};
    case ABBREVIATED_MONTH_NAME:
    case FULL_MONTH_NAME:
    case MONTH_DECIMAL:
      return civil::PartValues{kDate, 2, 1, 12};
    case DAY_OF_MONTH:
      return civil::PartValues{kDate, 3, 1, 31};
    case HOUR_24_DECIMAL:
    case HOUR_12_DECIMAL:
    case AM_PM:
      return civil::PartValues{kClock, 0, 0, 23};
    case MINUTE_DECIMAL:
      return civil::PartValues{kClock, 1, 0, 59};
    case SECOND_DECIMAL:
      return civil::PartValues{kClock, 2, 0, 59};
    case DAY_OF_YEAR_DECIMAL:
      return civil::PartValues{kYearDay, 0, 1, 366};
    default:
      return std::nullopt;
  }
}

const civil::NameTable& NamesOf(StrTimeSpecifier specifier) {
  static const auto kTables = [] {
    std::array<civil::NameTable, magic_enum::enum_count<StrTimeSpecifier>()>
      tables;
    for (size_t i = 0; i < tables.size(); ++i) {
      const auto named = magic_enum::enum_value<StrTimeSpecifier>(i);
      if (const auto values = ValuesOf(named)) {
        tables[i] = civil::MakeNames(*values, [&](int64_t micros, char* out) {
          return WriteSpecifier(
            named, ToLocalTime(timestamp_t{micros}, 0, {}, nullptr), out);
        });
      }
    }
    return tables;
  }();
  return kTables[*magic_enum::enum_index(specifier)];
}

bool AddSpecifier(civil::WritePlan& plan, StrTimeSpecifier specifier,
                  const LocalTime& constants, bool nanos) {
  if (const auto run = DigitsOf(specifier)) {
    if (!AddDigits(plan, *run)) {
      return false;
    }
    if (specifier != StrTimeSpecifier::NANOSECOND_PADDED) {
      return true;
    }
    if (nanos) {
      return AddDigits(plan, {civil::Word::kNano, 1, 3});
    }
    AddText(plan, "000");
    return true;
  }
  if (const auto values = ValuesOf(specifier)) {
    AddNames(plan, *values, NamesOf(specifier));
    return true;
  }
  if (specifier == StrTimeSpecifier::UTC_OFFSET) {
    std::array<char, Time::UTC_OFFSET_MAX_LENGTH> text;
    AddText(plan,
            {text.data(), WriteSpecifier(specifier, constants, text.data())});
    return true;
  }
  SDB_ASSERT(specifier == StrTimeSpecifier::TZ_NAME);
  AddText(plan, constants.zone);
  return true;
}

struct StrftimeFormat : StrTimeFormat {
  explicit StrftimeFormat(std::string_view text, QueryLocation location = {}) {
    const auto error = ParseFormatSpecifier(text, *this);
    if (!error.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
        ERR_MSG("Failed to parse format specifier ", text, ": ", error),
        CURSOR_POS(location));
    }
  }

  void AddFormatSpecifier(StrTimeSpecifier specifier) final {
    StrTimeFormat::AddFormatSpecifier(specifier);
    has_zone |= specifier == StrTimeSpecifier::UTC_OFFSET;
  }

  civil::OffsetPlans plans;
  bool has_zone = false;
};

bool PlanWrite(const StrftimeFormat& format, const LocalTime& constants,
               bool nanos, civil::WritePlan& plan) {
  for (size_t i = 0; i < format.specifiers.size(); ++i) {
    AddText(plan, format.literals[i]);
    if (!AddSpecifier(plan, format.specifiers[i], constants, nanos)) {
      return false;
    }
  }
  AddText(plan, format.literals.back());
  Finish(plan);
  return true;
}

char* WriteLiteral(const std::string& literal, char* out) {
  if (literal.size() > 1) {
    return absl::c_copy(literal, out);
  }
  *out = *literal.c_str();
  return out + literal.size();
}

char* WriteFormat(const StrftimeFormat& format, const LocalTime& local,
                  char* out) {
  for (size_t i = 0; i < format.specifiers.size(); ++i) {
    out = WriteLiteral(format.literals[i], out);
    out = WriteSpecifier(format.specifiers[i], local, out);
  }
  return WriteLiteral(format.literals.back(), out);
}

std::string ZoneName(const std::string& setting) {
  const auto offset = TimeZone::FixedOffset(setting);
  return offset ? absl::StrCat("GMT", Time::UTCOffsetText(*offset)) : setting;
}

struct StrftimeState final : FunctionLocalState {
  StrftimeState() = default;

  explicit StrftimeState(const ICUDateFunc::BindData& info)
    : zone{ZoneName(info.tz_setting)} {
    if (info.IsGregorian()) {
      clock.emplace(info);
    } else {
      calendar = info.calendar->Copy();
      calendar->SetFirstDayOfWeek(CAL_MONDAY);
      calendar->SetMinimalDaysInFirstWeek(4);
    }
  }

  civil::FormatCache<StrftimeFormat> formats;
  std::optional<civil::WallClock> clock;
  std::string zone;
  CalendarPtr calendar;
};

template<typename T>
struct StrftimeWriter {
  using Value = T;
  using Format = StrftimeFormat;

  static constexpr bool kNanos = kUnitsPerMicro<T> != 1;

  static bool Takes(const string_t&) { return true; }

  static int64_t MicrosOf(const T& value) {
    constexpr auto kInfinite = timestamp_t::ninfinity().value;
    if constexpr (std::is_same_v<T, date_t>) {
      return civil::IsDayOfFourDigitYear(value.days)
               ? value.days * civil::kMicrosPerDay
               : kInfinite;
    } else if constexpr (kNanos) {
      return value.IsFinite()
               ? DateTrunc::FloorDiv(value.value, kUnitsPerMicro<T>)
               : kInfinite;
    } else {
      return value.value;
    }
  }

  static uint32_t NanosOf(const T& value) {
    return static_cast<uint32_t>(
      DateTrunc::FloorMod(value.value, kUnitsPerMicro<T>));
  }

  static bool IsFinite(const T& value) { return value.IsFinite(); }

  static std::string_view Infinite(const T& value) {
    return value == T::infinity() ? Date::PINF.str : Date::NINF.str;
  }

  size_t MaxSize(const StrftimeFormat& format) const {
    constexpr size_t kMaxSpecifierSize = 11;
    return format.constant_size +
           format.specifiers.size() * (kMaxSpecifierSize + zone.size()) + 1;
  }

  bool Plan(const StrftimeFormat& format, int64_t offset,
            civil::WritePlan& plan) const {
    return !calendar &&
           PlanWrite(format, ToLocalTime(timestamp_t{0}, offset, zone, nullptr),
                     kNanos, plan);
  }

  char* Write(const StrftimeFormat& format, const T& value, int64_t offset,
              char* out) const {
    return WriteFormat(format, ToLocalTime(value, offset, zone, calendar), out);
  }

  civil::FormatCache<StrftimeFormat>& formats;
  const civil::WallClock* clock;
  std::string_view zone;
  Calendar* calendar;
};

template<typename T, bool kFormatFirst>
void Strftime(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& local =
    downCast<StrftimeState>(*ExecuteFunctionState::GetFunctionState(state));
  const StrftimeWriter<T> writer{
    .formats = local.formats,
    .clock = local.clock ? &*local.clock : nullptr,
    .zone = local.zone,
    .calendar = local.calendar.get(),
  };
  civil::VectorFormatter{writer, args.data[kFormatFirst],
                         args.data[!kFormatFirst], result}
    .Run(args.size());
}

template<bool kFormatFirst>
std::unique_ptr<FunctionData> CheckFormat(BindScalarFunctionInput& input) {
  constexpr idx_t kFormat = !kFormatFirst;
  const auto format = input.GetConstant(kFormat);
  if (!format.IsNull()) {
    const StrftimeFormat checked{
      StringValue::Get(format),
      input.GetArguments()[kFormat]->GetQueryLocation()};
  }
  return nullptr;
}

std::unique_ptr<FunctionLocalState> InitState(ExpressionState&,
                                              const BoundFunctionExpression&,
                                              FunctionData* bind_data) {
  return bind_data ? std::make_unique<StrftimeState>(
                       downCast<ICUDateFunc::BindData>(*bind_data))
                   : std::make_unique<StrftimeState>();
}

template<typename T>
void AddOrders(ScalarFunctionSet& set, const LogicalType& type) {
  constexpr bool kZoned =
    std::is_same_v<T, timestamp_tz_t> || std::is_same_v<T, timestamp_tz_ns_t>;
  ScalarFunction value_first{{{"data", type}, {"format", LogicalType::VARCHAR}},
                             LogicalType::VARCHAR,
                             Strftime<T, false>,
                             kZoned ? ICUDateFunc::Bind : CheckFormat<false>,
                             nullptr,
                             InitState};
  value_first.SetBucketRewriteCallback(kZoned ? ICUStrfTimeBucketRewrite
                                              : StrfTimeBucketRewrite);
  set.AddFunction(std::move(value_first));
  ScalarFunction format_first{
    {{"format", LogicalType::VARCHAR}, {"data", type}},
    LogicalType::VARCHAR,
    Strftime<T, true>,
    kZoned ? ICUDateFunc::Bind : CheckFormat<true>,
    nullptr,
    InitState};
  if (!kZoned) {
    format_first.SetBucketRewriteCallback(StrfTimeBucketRewrite);
  }
  set.AddFunction(std::move(format_first));
}

}  // namespace

ScalarFunctionSet StrfTimeFun::GetFunctions() {
  ScalarFunctionSet set{"strftime"};
  AddOrders<date_t>(set, LogicalType::DATE);
  AddOrders<timestamp_t>(set, LogicalType::TIMESTAMP);
  AddOrders<timestamp_ns_t>(set, LogicalType::TIMESTAMP_NS);
  set.SetFallible();
  return set;
}

ScalarFunctionSet ZonedStrftimeFunctions() {
  ScalarFunctionSet set{"strftime"};
  AddOrders<timestamp_tz_t>(set, LogicalType::TIMESTAMP_TZ);
  AddOrders<timestamp_tz_ns_t>(set, LogicalType::TIMESTAMP_TZ_NS);
  set.SetFallible();
  return set;
}

}  // namespace duckdb
