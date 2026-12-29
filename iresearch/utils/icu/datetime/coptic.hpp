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

#include "iresearch/utils/icu/datetime/calendar.hpp"

namespace duckdb {
namespace datetime {

//! The calendar that the Coptic and the Ethiopic calendars share: twelve months
//! of thirty days followed by a thirteenth month of five days, or six in every
//! fourth year. The systems differ only in the day their first year starts on
//! and in how they name their years.
class CopticEthiopicCalendar : public FieldCalendar {
 public:
  CopticEthiopicCalendar(std::unique_ptr<TimeZone> zone, int32_t epoch_offset_p)
    : FieldCalendar(std::move(zone)), epoch_offset(epoch_offset_p) {}

 protected:
  //! The thirteenth month is only five days long, or six in a leap year
  static constexpr auto LIMITS = LimitsOf({
    .era = {0, 0, 1, 1},
    .year = {1, 1, 5000000, 5000000},
    .month = {0, 0, 12, 12},
    .week_of_year = {1, 1, 52, 53},
    .date = {1, 1, 5, 30},
    .day_of_year = {1, 1, 365, 366},
    .day_of_week_in_month = {-1, -1, 1, 5},
    .extended_year = {-5000000, -5000000, 5000000, 5000000},
    .ordinal_month = {0, 0, 12, 12},
  });

  CopticEthiopicCalendar(const CopticEthiopicCalendar& other) = default;

  //! The era that an extended year belongs to
  virtual int32_t ExtendedYearToEra(int32_t eyear) const = 0;
  //! The year within its era that an extended year corresponds to
  virtual int32_t ExtendedYearToYear(int32_t eyear) const = 0;

  int64_t HandleComputeMonthStart(int32_t eyear, int32_t month,
                                  bool use_month) const override;
  void HandleComputeFields(int32_t julian_day) override;
  const CalendarLimits& GetLimits() const override { return LIMITS; }

 private:
  //! The Julian day that the first day of the first year falls on
  int32_t epoch_offset;
};

//! The Coptic calendar, counting from the Era of the Martyrs
class CopticCalendar : public CopticEthiopicCalendar {
 public:
  static constexpr int32_t BCE = 0;
  static constexpr int32_t CE = 1;

  explicit CopticCalendar(std::unique_ptr<TimeZone> zone)
    : CopticEthiopicCalendar(std::move(zone), 1824665) {}

  const char* GetType() const override { return "coptic"; }
  std::unique_ptr<Calendar> Copy() const override {
    return std::unique_ptr<Calendar>(new CopticCalendar(*this));
  }

 protected:
  CopticCalendar(const CopticCalendar& other) = default;

  int32_t ExtendedYearToEra(int32_t eyear) const override {
    return eyear <= 0 ? BCE : CE;
  }
  int32_t ExtendedYearToYear(int32_t eyear) const override {
    return eyear <= 0 ? 1 - eyear : eyear;
  }
  int32_t HandleGetExtendedYear() override;
};

//! The Ethiopic calendar, which numbers its years from the Incarnation (Amete
//! Mihret) and the years before it from the creation of the world (Amete Alem)
class EthiopicCalendar : public CopticEthiopicCalendar {
 public:
  static constexpr int32_t AMETE_ALEM = 0;
  static constexpr int32_t AMETE_MIHRET = 1;
  //! Amete Alem 5501 is Amete Mihret 1
  static constexpr int32_t AMETE_MIHRET_DELTA = 5500;

  explicit EthiopicCalendar(std::unique_ptr<TimeZone> zone,
                            int32_t epoch_offset = 1723856)
    : CopticEthiopicCalendar(std::move(zone), epoch_offset) {}

  const char* GetType() const override { return "ethiopic"; }
  std::unique_ptr<Calendar> Copy() const override {
    return std::unique_ptr<Calendar>(new EthiopicCalendar(*this));
  }

 protected:
  EthiopicCalendar(const EthiopicCalendar& other) = default;

  int32_t ExtendedYearToEra(int32_t eyear) const override {
    return eyear <= 0 ? AMETE_ALEM : AMETE_MIHRET;
  }
  int32_t ExtendedYearToYear(int32_t eyear) const override {
    return eyear <= 0 ? eyear + AMETE_MIHRET_DELTA : eyear;
  }
  int32_t HandleGetExtendedYear() override;
};

//! The Ethiopic calendar counting every year from the creation of the world, in
//! a single era
class EthiopicAmeteAlemCalendar : public EthiopicCalendar {
 public:
  explicit EthiopicAmeteAlemCalendar(std::unique_ptr<TimeZone> zone)
    : EthiopicCalendar(std::move(zone), -285019) {}

  const char* GetType() const override { return "ethiopic-amete-alem"; }
  std::unique_ptr<Calendar> Copy() const override {
    return std::unique_ptr<Calendar>(new EthiopicAmeteAlemCalendar(*this));
  }

 protected:
  static constexpr auto LIMITS = WithSingleEra(EthiopicCalendar::LIMITS);

  EthiopicAmeteAlemCalendar(const EthiopicAmeteAlemCalendar& other) = default;

  int32_t ExtendedYearToEra(int32_t eyear) const override { return AMETE_ALEM; }
  int32_t ExtendedYearToYear(int32_t eyear) const override { return eyear; }
  int32_t HandleGetExtendedYear() override {
    return FieldCalendar::HandleGetExtendedYear();
  }
  const CalendarLimits& GetLimits() const override { return LIMITS; }
};

}  // namespace datetime
}  // namespace duckdb
