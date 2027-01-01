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

#include "iresearch/utils/icu/datetime/coptic.hpp"

#include "iresearch/utils/icu/datetime/grego.hpp"

namespace duckdb::datetime {

int64_t CopticEthiopicCalendar::HandleComputeMonthStart(int32_t eyear,
                                                        int32_t month,
                                                        bool) const {
  const auto year = int64_t(eyear) + DateTrunc::FloorDiv(month, 13);
  return int64_t(epoch_offset)  // the day the first year starts on
         + 365 * year           // the whole years
         + DateTrunc::FloorDiv(year, int64_t(4))  // their leap days
         // the whole months, which are all thirty days long
         + 30 * DateTrunc::FloorMod(month, 13) -
         1;  // the day before the first of the month
}

void CopticEthiopicCalendar::HandleComputeFields(int32_t julian_day) {
  const auto days = int64_t(julian_day) - epoch_offset;
  if (days > std::numeric_limits<int32_t>::max() ||
      days < std::numeric_limits<int32_t>::min()) {
    Fail();
    return;
  }

  // the calendar repeats every four years, which are 1461 days
  const auto cycles = DateTrunc::FloorDiv(int32_t(days), 1461);
  const auto remainder = DateTrunc::FloorMod(int32_t(days), 1461);
  const auto eyear = 4 * cycles + (remainder / 365 - remainder / 1460);
  // the last day of a leap year is the sixth day of the thirteenth month
  auto doy = (remainder == 1460) ? 365 : (remainder % 365);
  const auto month = doy / 30;
  const auto dom = (doy % 30) + 1;
  ++doy;

  SetDate(ExtendedYearToEra(eyear), ExtendedYearToYear(eyear), eyear, month,
          dom, doy);
}

int32_t CopticCalendar::HandleGetExtendedYear() {
  if (NewerField(CAL_EXTENDED_YEAR, CAL_YEAR) == CAL_YEAR &&
      InternalGet(CAL_ERA, CE) == BCE) {
    return 1 - InternalGet(CAL_YEAR, 1);
  }
  return FieldCalendar::HandleGetExtendedYear();
}

int32_t EthiopicCalendar::HandleGetExtendedYear() {
  // the extended year is always an Amete Mihret year
  if (NewerField(CAL_EXTENDED_YEAR, CAL_YEAR) == CAL_YEAR &&
      InternalGet(CAL_ERA, AMETE_MIHRET) != AMETE_MIHRET) {
    return InternalGet(CAL_YEAR, 1) - AMETE_MIHRET_DELTA;
  }
  return FieldCalendar::HandleGetExtendedYear();
}

}  // namespace duckdb::datetime
