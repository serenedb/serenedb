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

#include "server/function/scalar/timestamptz/date_func.hpp"

#include <absl/strings/str_cat.h>

#include <limits>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/time_zone_names.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/values/text.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

ICUDateFunc::BindData::BindData(const BindData& other)
  : tz_setting(other.tz_setting),
    cal_setting(other.cal_setting),
    calendar(other.calendar->Copy()),
    lut(other.lut),
    zone(other.zone) {}

ICUDateFunc::BindData::BindData(const std::string& tz_setting_p,
                                const std::string& cal_setting_p)
  : tz_setting(tz_setting_p), cal_setting(cal_setting_p) {
  InitCalendar();
}

ICUDateFunc::BindData::BindData(ClientContext& context)
  : cal_setting("gregorian") {
  sdb::ConnectionContext::Get(context).TryGetCurrentSetting("TimeZone",
                                                            tz_setting);
  sdb::ConnectionContext::Get(context).TryGetCurrentSetting("Calendar",
                                                            cal_setting);

  InitCalendar();
}

std::unique_ptr<ICUDateFunc::BindData> ICUDateFunc::BindData::Gregorian(
  ClientContext& context) {
  std::string tz_setting;
  sdb::ConnectionContext::Get(context).TryGetCurrentSetting("TimeZone",
                                                            tz_setting);
  return std::make_unique<BindData>(tz_setting, "gregorian");
}

void ICUDateFunc::BindData::InitCalendar() {
  // Postgres always assumes times are given in the proleptic Gregorian
  // calendar, which is what our Gregorian calendar implements.
  auto tz = TimeZone::TryCreate(tz_setting);
  calendar = Calendar::TryCreate(
    cal_setting, tz ? std::move(tz) : TimeZone::TryCreate("UTC"));
  if (!calendar) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unable to create calendar."));
  }
  if (calendar->IsGregorian()) {
    lut = ZoneLUT::Get(calendar->GetTimeZone());
  }
  zone = TimestampTzZone::ForCalendar(*calendar);
}

bool ICUDateFunc::BindData::IsGregorian() const {
  return !zone || zone->Gregorian();
}

bool ICUDateFunc::BindData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<const BindData>(other_p);
  return calendar->Equals(*other.calendar);
}

ICUDateFunc::CalendarCacheState::CacheEntry&
ICUDateFunc::CalendarCacheState::GetEntry(const string_t& tz_id) {
  if (last && last->first.size() == tz_id.GetSize() &&
      memcmp(last->first.data(), tz_id.GetData(), tz_id.GetSize()) == 0) {
    return last->second;
  }
  const auto [found, is_new] = cache.try_emplace(tz_id.AsView());
  auto& entry = found->second;
  if (is_new) {
    // GetTimeZone may normalize the name - keep the original as the cache key
    auto resolved = tz_id.GetString();
    entry.tz = ICUHelpers::GetInputTimeZone(resolved, &entry.error);
    if (entry.tz) {
      auto* calendar =
        entry.calendar.emplace(*GetBaseCalendar(), cal_setting).GetCalendar();
      calendar->SetTimeZone(entry.tz->Copy());
      entry.zone = TimestampTzZone::WithoutTable(*calendar);
    }
  }
  last = &*found;
  return entry;
}

TZCalendar& ICUDateFunc::CalendarCacheState::GetTZCalendar(
  const string_t& tz_id) {
  auto& entry = GetEntry(tz_id);
  if (!entry.calendar) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(entry.error));
  }
  return *entry.calendar;
}

const TimestampTzZone* ICUDateFunc::CalendarCacheState::GetZone(
  const string_t& tz_id) {
  auto& entry = GetEntry(tz_id);
  if (!entry.zone) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(entry.error));
  }
  return entry.zone.get();
}

std::unique_ptr<ICUDateFunc::CastData> ICUDateFunc::BindCastZone(
  BindCastInput& input) {
  if (!input.context) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Missing context for a cast with a time zone."));
  }
  return std::make_unique<CastData>(BindData::Gregorian(*input.context));
}

std::unique_ptr<ICUDateFunc::CastData> ICUDateFunc::BindImplicitZone(
  BindCastInput& input, std::string_view source, std::string_view target) {
  auto result = BindCastZone(input);
  if (Settings::Get<DisableTimestamptzCastsSetting>(*input.context)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANNOT_COERCE),
                    ERR_MSG("Casting from ", source, " to ", target,
                            " without an explicit time zone has been "
                            "disabled  - use \"AT TIME ZONE ...\""));
  }
  return result;
}

static bool TryAddMicros(int64_t millis, uint64_t micros, int64_t& result) {
  return TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
           millis, Interval::MICROS_PER_MSEC, result) &&
         TryAddOperator::Operation<int64_t, int64_t, int64_t>(
           result, int64_t(micros), result);
}

void ICUDateFunc::ThrowInstantOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG(INSTANT_OUT_OF_RANGE));
}

timestamp_tz_t ICUDateFunc::GetTimeUnsafe(Calendar* calendar, uint64_t micros) {
  // Extract the new time
  const auto millis = calendar->GetTime();
  if (calendar->HasFailed()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unable to get calendar time."));
  }
  int64_t result;
  if (!TryAddMicros(millis, micros, result)) {
    Timestamp::ThrowOutOfRange();
  }
  return timestamp_tz_t(result);
}

bool ICUDateFunc::TryGetTime(Calendar* calendar, uint64_t micros,
                             timestamp_tz_t& result) {
  // Extract the new time
  auto millis = calendar->GetTime();
  if (calendar->HasFailed()) {
    return false;
  }

  // The time is a whole number of milliseconds, so converting it back to
  // microseconds can overflow.
  if (!TryAddMicros(millis, micros, millis)) {
    return false;
  }

  // Now make sure the value is in range
  result.value = millis;
  return IsInRange(result);
}

timestamp_tz_t ICUDateFunc::GetTime(Calendar* calendar, uint64_t micros) {
  timestamp_tz_t result;
  if (!TryGetTime(calendar, micros, result)) {
    ThrowInstantOutOfRange();
  }
  return result;
}

bool ICUDateFunc::TryFromNaive(Calendar* calendar, timestamp_t naive,
                               timestamp_tz_t& result) {
  if (!naive.IsFinite()) {
    result = timestamp_tz_t(naive);
    return true;
  }
  if (calendar->IsGregorian()) {
    return TimestampTzZone::TryResolveIn(calendar->GetTimeZone(), naive.value,
                                         result.value) &&
           IsInRange(result);
  }
  return TryGetTime(calendar,
                    SetComponents(calendar, Timestamp::GetComponents(naive)),
                    result);
}

bool ICUDateFunc::TryGetTimeNS(Calendar* calendar, uint64_t nanos,
                               timestamp_tz_ns_t& result) {
  timestamp_tz_t tstz_micros;
  if (!TryGetTime(calendar, nanos / Interval::NANOS_PER_MICRO, tstz_micros)) {
    return false;
  }

  nanos %= Interval::NANOS_PER_MICRO;
  timestamp_t us(tstz_micros);
  timestamp_ns_t ns;
  if (!Timestamp::TryFromTimestampNanos(us, nanos, ns)) {
    return false;
  }
  result.value = ns.value;
  return true;
}

uint64_t ICUDateFunc::SetTimeNS(Calendar* calendar, timestamp_tz_ns_t date) {
  int64_t millis = date.value / Interval::NANOS_PER_MSEC;
  int64_t nanos = date.value % Interval::NANOS_PER_MSEC;
  if (nanos < 0) {
    --millis;
    nanos += Interval::NANOS_PER_MSEC;
  }

  calendar->SetTime(millis);
  return uint64_t(nanos);
}

bool ICUDateFunc::TryGetTimeTZOffset(Calendar* calendar, int32_t& offset) {
  offset = ExtractField(calendar, CAL_ZONE_OFFSET);
  offset += ExtractField(calendar, CAL_DST_OFFSET);
  offset /= Interval::MSECS_PER_SEC;
  return offset >= dtime_tz_t::MIN_OFFSET && offset <= dtime_tz_t::MAX_OFFSET;
}

bool ICUDateFunc::TryGetTimeTZInputOffset(const TimeZone& zone,
                                          std::string_view name,
                                          timestamp_t local, bool dated,
                                          int32_t& offset) {
  datetime::TimeZoneTransition transition;
  if (!dated && !name.empty() && !TimeZoneNames::FindAbbreviation(name) &&
      zone.GetNextTransition(std::numeric_limits<int64_t>::min(), true,
                             transition)) {
    return false;
  }
  int32_t raw_offset;
  int32_t dst_offset;
  zone.GetOffsetFromLocal(
    DateTrunc::FloorDiv(local.value, Interval::MICROS_PER_MSEC), raw_offset,
    dst_offset);
  offset = (raw_offset + dst_offset) / Interval::MSECS_PER_SEC;
  return true;
}

timestamp_t ICUDateFunc::LocalToday(const TimeZone& zone, int64_t now) {
  int32_t raw_offset;
  int32_t dst_offset;
  zone.GetOffset(now, raw_offset, dst_offset);
  const auto local =
    (now + raw_offset + dst_offset) * Interval::MICROS_PER_MSEC;
  return timestamp_t(local - local % Interval::MICROS_PER_DAY);
}

int32_t ICUDateFunc::GetTimeTZOffset(Calendar* calendar) {
  int32_t offset;
  if (!TryGetTimeTZOffset(calendar, offset)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE),
                    ERR_MSG(TimeTZOffsetError(offset)));
  }
  return offset;
}

std::string ICUDateFunc::TimeTZOffsetError(int32_t offset) {
  interval_t interval{0, 0, offset * Interval::MICROS_PER_SEC};
  return absl::StrCat(
    "Time zone offset ", Interval::ToString(interval),
    " is out of range, expected a value between -15:59:59 and +15:59:59");
}

int32_t ICUDateFunc::SubtractField(Calendar* calendar, CalendarField field,
                                   timestamp_tz_t end_date) {
  const auto millis =
    DateTrunc::FloorDiv(end_date.value, Interval::MICROS_PER_MSEC);
  const auto sub = calendar->FieldDifference(millis, field);
  if (calendar->HasFailed()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Unable to subtract calendar part"));
  }
  return sub;
}

}  // namespace duckdb
