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

#include <array>
#include <string_view>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/icu/datetime/grego.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"

namespace duckdb::datetime {

//! The fields of a calendar. The order matters: several computations resolve a
//! range of fields.
enum CalendarField : uint8_t {
  CAL_ERA = 0,
  CAL_YEAR,
  CAL_MONTH,
  CAL_WEEK_OF_YEAR,
  CAL_WEEK_OF_MONTH,
  CAL_DATE,
  CAL_DAY_OF_YEAR,
  CAL_DAY_OF_WEEK,
  CAL_DAY_OF_WEEK_IN_MONTH,
  CAL_AM_PM,
  CAL_HOUR,
  CAL_HOUR_OF_DAY,
  CAL_MINUTE,
  CAL_SECOND,
  CAL_MILLISECOND,
  CAL_ZONE_OFFSET,
  CAL_DST_OFFSET,
  CAL_YEAR_WOY,
  CAL_DOW_LOCAL,
  CAL_EXTENDED_YEAR,
  CAL_JULIAN_DAY,
  CAL_MILLISECONDS_IN_DAY,
  CAL_IS_LEAP_MONTH,
  CAL_ORDINAL_MONTH,
  CAL_FIELD_COUNT,
};

//! Days of the week, as used by CAL_DAY_OF_WEEK
enum CalendarDayOfWeek : uint8_t {
  CAL_SUNDAY = 1,
  CAL_MONDAY = 2,
  CAL_TUESDAY = 3,
  CAL_WEDNESDAY = 4,
  CAL_THURSDAY = 5,
  CAL_FRIDAY = 6,
  CAL_SATURDAY = 7,
};

//! Which of the four limits of a field is being asked for
enum class LimitType : uint8_t {
  MINIMUM = 0,
  GREATEST_MINIMUM = 1,
  LEAST_MAXIMUM = 2,
  MAXIMUM = 3,
};

//! The limits of a field, in the order of LimitType
using FieldLimits = std::array<int32_t, 4>;
using CalendarLimits = std::array<FieldLimits, CAL_FIELD_COUNT>;

//! The limits in which the calendar systems differ
struct SystemLimits {
  FieldLimits era;
  FieldLimits year;
  FieldLimits month;
  FieldLimits week_of_year;
  FieldLimits date;
  FieldLimits day_of_year;
  FieldLimits day_of_week_in_month;
  //! The week-based year has the limits of the extended year
  FieldLimits extended_year;
  FieldLimits ordinal_month;
};

//! Adds the limits that every calendar system shares. The limits of the week of
//! a month are not among them, because they depend on what the first week is.
consteval CalendarLimits LimitsOf(const SystemLimits& system) {
  constexpr auto HOUR = int32_t(MILLIS_PER_HOUR);
  CalendarLimits limits{};
  limits[CAL_ERA] = system.era;
  limits[CAL_YEAR] = system.year;
  limits[CAL_MONTH] = system.month;
  limits[CAL_WEEK_OF_YEAR] = system.week_of_year;
  limits[CAL_DATE] = system.date;
  limits[CAL_DAY_OF_YEAR] = system.day_of_year;
  limits[CAL_DAY_OF_WEEK_IN_MONTH] = system.day_of_week_in_month;
  limits[CAL_YEAR_WOY] = limits[CAL_EXTENDED_YEAR] = system.extended_year;
  limits[CAL_ORDINAL_MONTH] = system.ordinal_month;
  limits[CAL_DAY_OF_WEEK] = limits[CAL_DOW_LOCAL] = {1, 1, 7, 7};
  limits[CAL_AM_PM] = limits[CAL_IS_LEAP_MONTH] = {0, 0, 1, 1};
  limits[CAL_HOUR] = {0, 0, 11, 11};
  limits[CAL_HOUR_OF_DAY] = {0, 0, 23, 23};
  limits[CAL_MINUTE] = limits[CAL_SECOND] = {0, 0, 59, 59};
  limits[CAL_MILLISECOND] = {0, 0, 999, 999};
  limits[CAL_ZONE_OFFSET] = {-24 * HOUR, -16 * HOUR, 12 * HOUR, 30 * HOUR};
  limits[CAL_DST_OFFSET] = {-HOUR, -HOUR, 2 * HOUR, 2 * HOUR};
  limits[CAL_JULIAN_DAY] = {MIN_JULIAN, MIN_JULIAN, MAX_JULIAN, MAX_JULIAN};
  limits[CAL_MILLISECONDS_IN_DAY] = {0, 0, 24 * HOUR - 1, 24 * HOUR - 1};
  return limits;
}

//! The same limits for a system in which every year belongs to one era
consteval CalendarLimits WithSingleEra(CalendarLimits limits) {
  limits[CAL_ERA] = {};
  return limits;
}

//! A calendar system combined with a time zone: converts between an instant and
//! the fields (year, month, day, ...) that describe it, and performs arithmetic
//! on those fields.
//!
//! Times are whole milliseconds since 1970-01-01 UTC, which is what an int64_t
//! holds exactly over the whole range the calendars cover. The astronomical
//! calculations that the lunisolar calendars need work in fractional
//! milliseconds, and those are doubles, but they are the only place where an
//! instant is not a whole number.
class Calendar {
 public:
  virtual ~Calendar() = default;

  //! Creates a calendar of the given type, or nullptr if the type is not known.
  //! An empty type produces the default (Gregorian) calendar.
  static std::unique_ptr<Calendar> TryCreate(const std::string& type,
                                             std::unique_ptr<TimeZone> zone);
  //! The names of all supported calendar systems, in lexicographic order
  static const std::vector<std::string>& GetAvailableTypes();
  //! The current time, in milliseconds since 1970-01-01 UTC
  static int64_t GetNow();

  virtual std::unique_ptr<Calendar> Copy() const = 0;
  //! The name of the calendar system, e.g. "gregorian"
  virtual const char* GetType() const = 0;
  bool IsGregorian() const {
    return std::string_view{GetType()} == "gregorian";
  }

  virtual const TimeZone& GetTimeZone() const = 0;
  virtual void SetTimeZone(std::unique_ptr<TimeZone> zone) = 0;
  //! Whether the two calendars would produce the same results
  virtual bool Equals(const Calendar& other) const = 0;

  //! Sets the calendar to an instant, discarding all field values
  virtual void SetTime(int64_t millis) = 0;
  //! The instant that the calendar is set to, computing it from the fields if
  //! needed
  virtual int64_t GetTime() = 0;
  //! The value of a field, computing the fields from the time if needed
  virtual int32_t Get(CalendarField field) = 0;
  //! Whether the last operation ran into a value that the calendar cannot
  //! represent
  virtual bool HasFailed() const = 0;
  //! Sets a field. The time is recomputed the next time it is needed.
  virtual void Set(CalendarField field, int32_t value) = 0;
  virtual void Clear(CalendarField field) = 0;
  //! Adds an amount to a field, keeping the wall clock time invariant for date
  //! fields. Several adds make up one operation, so a failure in any of them is
  //! kept until the next call to SetTime rather than being cleared by the add
  //! that follows it.
  virtual void Add(CalendarField field, int32_t amount) = 0;
  //! The number of times the field has to be incremented to reach the target
  //! instant
  virtual int32_t FieldDifference(int64_t target, CalendarField field) = 0;

  //! The largest value a field can ever have
  virtual int32_t GetMaximum(CalendarField field) const = 0;
  //! The largest value a field can have given the other fields of the current
  //! date
  virtual int32_t GetActualMaximum(CalendarField field) = 0;

  virtual void SetFirstDayOfWeek(int32_t dow) = 0;
  virtual void SetMinimalDaysInFirstWeek(int32_t days) = 0;
};

//! A calendar whose fields are computed lazily. Setting a field records the
//! order in which it was set, and the time is recomputed from the most recently
//! set combination of fields that describes a date. Every calendar system is a
//! subclass that fills in how its fields relate to a Julian day.
class FieldCalendar : public Calendar {
 public:
  //! A row of a resolution table lists the fields that all have to be set for
  //! the row to apply, terminated by RESOLVE_STOP. The row resolves to its
  //! first field, unless that one is tagged with RESOLVE_REMAP, in which case
  //! the tag holds the field it resolves to.
  static constexpr int32_t RESOLVE_STOP = -1;
  static constexpr int32_t RESOLVE_REMAP = 32;
  //! A group of rows, terminated by a null row. Groups are tried in order.
  using ResolutionGroup = const int32_t* const*;
  //! A table of groups, terminated by a null group
  using ResolutionTable = const ResolutionGroup*;

  const TimeZone& GetTimeZone() const override { return *zone; }
  void SetTimeZone(std::unique_ptr<TimeZone> zone_p) override;
  bool Equals(const Calendar& other) const override;

  void SetTime(int64_t millis) override;
  int64_t GetTime() override;
  int32_t Get(CalendarField field) override;
  bool HasFailed() const override { return failed; }
  void Set(CalendarField field, int32_t value) override;
  void Clear(CalendarField field) override;
  void Add(CalendarField field, int32_t amount) override {
    AddChecked(field, amount);
  }
  int32_t FieldDifference(int64_t target, CalendarField field) override;

  int32_t GetMaximum(CalendarField field) const override {
    return GetLimit(field, LimitType::MAXIMUM);
  }
  int32_t GetActualMaximum(CalendarField field) override;

  int32_t GetFirstDayOfWeek() const { return first_day_of_week; }
  void SetFirstDayOfWeek(int32_t dow) override;
  int32_t GetMinimalDaysInFirstWeek() const {
    return minimal_days_in_first_week;
  }
  void SetMinimalDaysInFirstWeek(int32_t days) override;

 protected:
  explicit FieldCalendar(std::unique_ptr<TimeZone> zone);
  FieldCalendar(const FieldCalendar& other);

  //! The Julian day of the day before the first day of a month, in this
  //! calendar system. If use_month is false the month is ignored and the day
  //! before the year start is returned.
  virtual int64_t HandleComputeMonthStart(int32_t eyear, int32_t month,
                                          bool use_month) const = 0;
  //! The number of days in a month of this calendar system, which follows from
  //! where the months start unless the system can describe it more directly
  virtual int32_t HandleGetMonthLength(int32_t eyear, int32_t month) const;
  //! The number of days in a year of this calendar system
  virtual int32_t HandleGetYearLength(int32_t eyear) const;
  //! Computes the era, year, month, day of month, day of year and extended year
  //! of a Julian day
  virtual void HandleComputeFields(int32_t julian_day) = 0;
  //! The extended year that the currently set fields describe, which is the
  //! year itself unless the system counts its years differently
  virtual int32_t HandleGetExtendedYear() {
    return InternalGet(NewerField(CAL_EXTENDED_YEAR, CAL_YEAR), 1);
  }
  virtual const CalendarLimits& GetLimits() const = 0;
  //! The month that a year starts with, for calendars that do not start at
  //! month 0
  virtual int32_t GetDefaultMonthInYear(int32_t eyear) const { return 0; }
  //! The day that a month starts with, for calendars that do not start at day 1
  virtual int32_t GetDefaultDayInMonth(int32_t eyear, int32_t month) const {
    return 1;
  }
  //! The extended year that a year and week of the week-based year describe
  int32_t HandleGetExtendedYearFromWeekFields(int32_t year_woy, int32_t woy);
  //! The order in which the fields that describe a date are tried, which a
  //! calendar system whose months are not identified by a number alone
  //! overrides
  virtual ResolutionTable GetDatePrecedence() const { return DATE_PRECEDENCE; }

  //! The value of a field without triggering a recomputation
  int32_t InternalGet(CalendarField field) const { return fields[field]; }
  int32_t InternalGet(CalendarField field, int32_t default_value) const {
    return stamp[field] > STAMP_UNSET ? fields[field] : default_value;
  }
  //! Sets a field as part of a computation, which does not affect the
  //! resolution order
  void InternalSet(CalendarField field, int32_t value) {
    fields[field] = value;
    stamp[field] = STAMP_INTERNALLY_SET;
  }
  //! Sets the fields of a date in a system whose months follow one another
  void SetDate(int32_t era, int32_t year, int32_t eyear, int32_t month,
               int32_t dom, int32_t doy) {
    InternalSet(CAL_ERA, era);
    InternalSet(CAL_YEAR, year);
    InternalSet(CAL_EXTENDED_YEAR, eyear);
    InternalSet(CAL_MONTH, month);
    InternalSet(CAL_ORDINAL_MONTH, month);
    InternalSet(CAL_DATE, dom);
    InternalSet(CAL_DAY_OF_YEAR, doy);
  }
  bool IsSet(CalendarField field) const { return stamp[field] != STAMP_UNSET; }
  //! The month of the current fields, which can be given as a month or as an
  //! ordinal month
  int32_t InternalGetMonth() const;
  int32_t InternalGetMonth(int32_t default_value) const;
  //! The more recently set of the two fields
  CalendarField NewerField(CalendarField field, CalendarField alternate) const {
    return stamp[alternate] > stamp[field] ? alternate : field;
  }
  //! The instant the calendar is set to, without recomputing it
  int64_t GetTimeInternal() const { return time; }

  //! Records that the current operation cannot be represented
  void Fail() const { failed = true; }
  bool HasFailedInternal() const { return failed; }
  //! Starts a new operation, which is not affected by whatever went wrong
  //! before it
  void ClearFailure() { failed = false; }

  //! Arithmetic that reports whether the result no longer fits, which the field
  //! resolution has to detect because a date that cannot be represented must
  //! not silently wrap around
  static bool TryAdd(int32_t left, int32_t right, int32_t& result) {
    return !__builtin_add_overflow(left, right, &result);
  }
  static bool TryMultiply(int32_t left, int32_t right, int32_t& result) {
    return !__builtin_mul_overflow(left, right, &result);
  }
  //! Moves a month outside of a year of twelve months into range, adjusting the
  //! year with it. Fails if that year cannot be represented.
  bool MoveMonthIntoYear(int32_t& eyear, int32_t& month) const {
    if (month < 0 || month > 11) {
      if (!TryAdd(eyear, DateTrunc::FloorDiv(month, 12), eyear)) {
        Fail();
        return false;
      }
      month = DateTrunc::FloorMod(month, 12);
    }
    return true;
  }

  int32_t GetLimit(CalendarField field, LimitType type) const;
  //! The Julian day at which the current fields resolve, ignoring the time of
  //! day
  virtual int32_t HandleComputeJulianDay(CalendarField best_field);

  //! Sets up a clone for a GetActualMaximum or GetActualMinimum computation of
  //! a field
  void PrepareGetActual(CalendarField field, bool is_minimum);
  //! Makes sure that both the time and the fields are up to date
  void Complete();
  //! A copy of this calendar that the field machinery can be used on
  std::unique_ptr<FieldCalendar> CopyFields() const;

  //! Tries to work out the difference from the average length of the field,
  //! which avoids the search when the guess turns out to bracket the answer.
  //! Returns false if it does not.
  int32_t TryGuessDifference(int64_t start, int64_t target, CalendarField field,
                             int32_t& result);

  //! The operations that make up a public one. Like ICU, which threads a single
  //! error code through an operation, they do nothing once something has gone
  //! wrong, so that a failure is reported instead of a value computed from a
  //! broken intermediate state.
  void SetTimeChecked(int64_t millis);
  int64_t GetTimeChecked();
  int32_t GetChecked(CalendarField field);
  //! Calendar systems whose months do not simply follow one another override
  //! this
  virtual void AddChecked(CalendarField field, int32_t amount);
  int32_t GetActualMaximumChecked(CalendarField field);
  int32_t GetActualMinimumChecked(CalendarField field);
  //! Clamps a field to the range that it can actually have
  void PinField(CalendarField field);

 private:
  //! A field that was never set
  static constexpr int32_t STAMP_UNSET = 0;
  //! A field that was set by a computation rather than by the caller
  static constexpr int32_t STAMP_INTERNALLY_SET = 1;
  //! The first value that is handed out to a field that the caller sets
  static constexpr int32_t STAMP_MINIMUM_USER = 2;

  //! Recomputes the time from the fields
  void ComputeTime();
  //! Recomputes the fields from the time
  void ComputeFields();
  void ComputeWeekFields();
  int64_t ComputeMillisInDay() const;
  //! The total offset that applies to a local time that is split into a day and
  //! a time of day
  int32_t ComputeZoneOffset(int64_t millis, int64_t millis_in_day) const;
  int32_t ComputeJulianDay();
  void UpdateTime();
  void PrepareChange();
  //! The highest stamp of a range of fields
  int32_t NewestStamp(CalendarField first, CalendarField last,
                      int32_t best_so_far) const;
  //! The field of the resolution table that was most recently set
  CalendarField ResolveFields(ResolutionTable table) const;
  //! The 0-based day of week of the current fields, relative to the first day
  //! of the week
  int32_t GetLocalDOW() const;
  //! Walks a field from one limit towards the other until it stops normalizing
  //! to itself
  int32_t GetActualHelper(CalendarField field, int32_t start_value,
                          int32_t end_value);
  //! Compacts the stamps once they run out, preserving the order in which
  //! fields were set
  void RecalculateStamps();
  //! The week number of a day within a period that starts on the given day of
  //! week
  int32_t WeekNumber(int32_t desired_day, int32_t day_of_period,
                     int32_t day_of_week) const;

  static const ResolutionGroup DATE_PRECEDENCE[];
  static const ResolutionGroup YEAR_PRECEDENCE[];
  static const ResolutionGroup DOW_PRECEDENCE[];
  static const ResolutionGroup MONTH_PRECEDENCE[];

 protected:
  //! The proleptic Gregorian fields of the current Julian day, which every
  //! calendar system is computed from
  int32_t gregorian_year{0};
  int8_t gregorian_month{0};
  int8_t gregorian_dom{0};
  int16_t gregorian_doy{0};

 private:
  std::unique_ptr<TimeZone> zone;
  //! The instant the calendar is set to, valid if time_set
  int64_t time{0};
  int32_t fields[CAL_FIELD_COUNT]{};
  //! For every field, when it was set relative to the other fields
  int32_t stamp[CAL_FIELD_COUNT]{};
  int32_t next_stamp{STAMP_MINIMUM_USER};
  bool time_set{false};
  bool fields_set{false};
  bool all_fields_set{false};
  //! Whether the fields still have to be computed from the time
  bool fields_virtually_set{false};
  //! Whether the last operation ran into a value that cannot be represented
  mutable bool failed{false};
  int32_t first_day_of_week{CAL_SUNDAY};
  int32_t minimal_days_in_first_week{1};
};

}  // namespace duckdb::datetime
