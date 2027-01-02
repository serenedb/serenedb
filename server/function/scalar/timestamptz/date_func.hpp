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

#pragma once

#include <limits>
#include <optional>
#include <string_view>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/timestamp_tz_zone.hpp"
#include "iresearch/utils/icu/datetime/tz_calendar.hpp"
#include "iresearch/utils/icu/datetime/zone_lut.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/function.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

struct ICUDateFunc : ICUHelpers {
  struct BindData : public FunctionData {
    explicit BindData(ClientContext& context);
    BindData(const std::string& tz_setting, const std::string& cal_setting);
    BindData(const BindData& other);

    static std::unique_ptr<BindData> Gregorian(ClientContext& context);

    std::string tz_setting;
    std::string cal_setting;
    CalendarPtr calendar;
    std::shared_ptr<const ZoneLUT> lut;
    std::shared_ptr<const TimestampTzZone> zone;

    bool Equals(const FunctionData& other_p) const override;
    std::unique_ptr<FunctionData> Copy() const override {
      return std::make_unique<BindData>(*this);
    }

    void InitCalendar();
    bool IsGregorian() const;
  };

  struct CastData : public BoundCastData {
    explicit CastData(std::unique_ptr<FunctionData> info_p)
      : info(std::move(info_p)) {}

    std::unique_ptr<BoundCastData> Copy() const override {
      return std::make_unique<CastData>(info->Copy());
    }

    std::unique_ptr<FunctionData> info;
  };

  static BindData& GetInfo(BoundCastData& cast_data) {
    return downCast<BindData>(*downCast<CastData>(cast_data).info);
  }
  //! Binds the session's time zone for a cast
  static std::unique_ptr<CastData> BindCastZone(BindCastInput& input);
  //! The same for a cast that 'disable_timestamptz_casts' forbids
  static std::unique_ptr<CastData> BindImplicitZone(BindCastInput& input,
                                                    std::string_view source,
                                                    std::string_view target);

  //! The rows of a cast that need the time zone. A TRY_CAST makes the ones that
  //! fail NULL
  class ZonedRows {
   public:
    explicit ZonedRows(CastParameters& parameters)
      : parameters(parameters), info(GetInfo(*parameters.cast_data)) {}

    const ZoneLUT& GetTable() const {
      return info.lut ? *info.lut : ZoneLUT::Empty();
    }

    const TimestampTzZone* GetZone() const { return info.zone.get(); }

    void Fail(std::string_view error,
              int errcode = ERRCODE_DATETIME_VALUE_OUT_OF_RANGE) {
      all_converted = false;
      HandleCastError::AssignError(error, parameters, errcode);
    }

    bool AllConverted() const { return all_converted; }

   private:
    CastParameters& parameters;
    const BindData& info;
    bool all_converted = true;
  };

  //! Per-thread cache of resolved time zones. Resolving a time zone name looks
  //! the name up and then builds a zone and a calendar for it, so functions
  //! with per-row time zone arguments must resolve each distinct zone only once
  //! per thread.
  struct CalendarCacheState : public FunctionLocalState {
    struct CacheEntry {
      //! The resolved time zone (nullptr if the name is invalid)
      std::unique_ptr<TimeZone> tz;
      //! Copy of the base calendar with the time zone applied (empty if the
      //! name is invalid)
      std::optional<TZCalendar> calendar;
      std::shared_ptr<const TimestampTzZone> zone;
      //! The resolution error for invalid time zone names
      std::unique_ptr<irs::pg::SqlErrorData> error;
    };

    explicit CalendarCacheState(const BindData& info)
      : cal_setting(info.cal_setting) {
      session.calendar.emplace(*info.calendar, cal_setting);
      session.zone = info.zone;
    }

    static CacheEntry& CheckKnown(CacheEntry& entry) {
      if (!entry.calendar) [[unlikely]] {
        irs::ThrowSqlError(*entry.error);
      }
      return entry;
    }
    //! Returns a calendar for the time zone. Throws for unknown zones.
    TZCalendar& GetTZCalendar(const string_t& tz_id) {
      return *CheckKnown(GetEntry(tz_id)).calendar;
    }
    Calendar* GetCalendar(const string_t& tz_id) {
      return GetTZCalendar(tz_id).GetCalendar();
    }
    const TimestampTzZone* GetZone(const string_t& tz_id) {
      return CheckKnown(GetEntry(tz_id)).zone.get();
    }
    const TimeZone* TryGetTimeZone(const string_t& tz_id) {
      return GetEntry(tz_id).tz.get();
    }

    CacheEntry& ZoneOfText(const string_t& tz_id) {
      return tz_id.GetSize() == 0 ? session : GetEntry(tz_id);
    }

    Calendar* GetBaseCalendar() { return session.calendar->GetCalendar(); }

   private:
    CacheEntry& GetEntry(const string_t& tz_id);

    CacheEntry session;
    std::string cal_setting;
    irs::containers::NodeHashMap<std::string, CacheEntry> cache;
    //! Exploit locality for timestamp rows
    std::pair<const std::string, CacheEntry>* last = nullptr;
  };

  //! Binds a default calendar object for use by the function
  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input) {
    return std::make_unique<BindData>(input.GetClientContext());
  }
  static std::unique_ptr<FunctionData> BindGregorian(
    BindScalarFunctionInput& input) {
    return BindData::Gregorian(input.GetClientContext());
  }
  //! Initializes a CalendarCacheState from the function's BindData
  static std::unique_ptr<FunctionLocalState> InitCalendarCache(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data) {
    return std::make_unique<CalendarCacheState>(downCast<BindData>(*bind_data));
  }
  //! Initializes a CalendarCacheState from a cast's CastData
  static std::unique_ptr<FunctionLocalState> InitCastCalendarCache(
    CastLocalStateParameters& parameters) {
    return std::make_unique<CalendarCacheState>(GetInfo(*parameters.cast_data));
  }

  //! Gets the timestamp from the calendar, throwing if it is not in range.
  static bool TryGetTime(Calendar* calendar, uint64_t micros,
                         timestamp_tz_t& result);
  //! Gets the timestamp from the calendar, throwing if it is not in range.
  static timestamp_tz_t GetTime(Calendar* calendar, uint64_t micros);
  //! Gets the timestamp from the calendar, assuming it is in range.
  static timestamp_tz_t GetTimeUnsafe(Calendar* calendar, uint64_t micros = 0);
  //! Sets the calendar to the timestamp, returning the unused ns part
  static uint64_t SetTimeNS(Calendar* calendar, timestamp_tz_ns_t date);
  //! Extracts the UTC offset (in seconds) of the calendar, returns false if a
  //! TIMETZ cannot represent it
  static bool TryGetTimeTZOffset(Calendar* calendar, int32_t& offset);
  static bool TryGetTimeTZInputOffset(const TimeZone& zone,
                                      std::string_view name, timestamp_t local,
                                      bool dated, int32_t& offset);
  static timestamp_t LocalToday(const TimeZone& zone, int64_t now);
  //! Extracts the UTC offset (in seconds) of the calendar, throws if a TIMETZ
  //! cannot represent it
  static int32_t GetTimeTZOffset(Calendar* calendar);
  static std::string TimeTZOffsetError(int32_t offset);
  [[noreturn]] static void ThrowTimeTZOffset(int32_t offset);
  //! Subtracts the field of the given date from the calendar
  static int32_t SubtractField(Calendar* calendar, CalendarField field,
                               timestamp_tz_t end_date);
  //! Adds the timestamp and the interval using the calendar
  static timestamp_tz_t Add(TZCalendar& calendar, timestamp_tz_t timestamp,
                            interval_t interval);
  //! Subtracts the interval from the timestamp using the calendar
  static timestamp_tz_t Sub(TZCalendar& calendar, timestamp_tz_t timestamp,
                            interval_t interval) {
    return Add(calendar, timestamp, Interval::Invert(interval));
  }

  static constexpr std::string_view INSTANT_OUT_OF_RANGE =
    "ICU date overflows timestamp range";
  static constexpr int64_t FIRST_DAY_START =
    std::numeric_limits<int64_t>::min() / Interval::MICROS_PER_DAY *
    Interval::MICROS_PER_DAY;

  static bool IsInRange(timestamp_tz_t instant) {
    return instant.value >= FIRST_DAY_START &&
           instant != timestamp_tz_t::infinity();
  }

  [[noreturn]] static void ThrowInstantOutOfRange();

  static bool TryFromNaive(const TimestampTzZone* zone, timestamp_t naive,
                           timestamp_tz_t& result) {
    if (!zone || !naive.IsFinite()) {
      result = timestamp_tz_t(naive);
      return true;
    }
    return zone->TryResolve(naive.value, result.value) && IsInRange(result);
  }
  static bool TryFromNaive(const TimeZone& zone, timestamp_t naive,
                           timestamp_tz_t& result) {
    return TimestampTzZone::TryResolveIn(zone, naive.value, result.value) &&
           IsInRange(result);
  }
  static bool TryFromNaive(Calendar* calendar, timestamp_t naive,
                           timestamp_tz_t& result);
  static bool TryFromNaive(CalendarCacheState::CacheEntry& entry,
                           timestamp_t naive, timestamp_tz_t& result) {
    const auto* const zone = entry.zone.get();
    return !zone || zone->Gregorian()
             ? TryFromNaive(zone, naive, result)
             : TryFromNaive(entry.calendar->GetCalendar(), naive, result);
  }

  template<typename ZONE>
  static timestamp_tz_t FromNaive(ZONE* zone, timestamp_t naive) {
    timestamp_tz_t result;
    if (!TryFromNaive(zone, naive, result)) {
      ThrowInstantOutOfRange();
    }
    return result;
  }

  //! Truncates the calendar time to the given part precision
  using part_trunc_t = void (*)(Calendar* calendar, uint64_t& micros);
  static part_trunc_t TruncationFactory(DatePartSpecifier part);
  static bool IsCalendarUnit(const TimestampTzZone* zone,
                             DatePartSpecifier part);
  static timestamp_tz_t Truncate(const TimestampTzZone* zone,
                                 Calendar* calendar, DatePartSpecifier part,
                                 timestamp_tz_t input);

  //! Subtracts the two times at the given part precision
  static int64_t Subtract(Calendar* calendar, DatePartSpecifier part,
                          timestamp_tz_t start_date, timestamp_tz_t end_date);
  //! Subtracts the first moments of two parts. It counts from the later one:
  //! where a clock change skips midnight, the earlier part begins after it.
  static int64_t SubtractTruncated(Calendar* calendar, DatePartSpecifier part,
                                   timestamp_tz_t start_date,
                                   timestamp_tz_t end_date);
};

}  // namespace duckdb
