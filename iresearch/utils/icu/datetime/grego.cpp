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

#include "iresearch/utils/icu/datetime/grego.hpp"

namespace duckdb::datetime {

const int16_t Grego::DAYS_BEFORE[24] = {0,   31,  59,  90,  120, 151, 181, 212,
                                        243, 273, 304, 334, 0,   31,  60,  91,
                                        121, 152, 182, 213, 244, 274, 305, 335};

const int8_t Grego::MONTH_LENGTH[24] = {31, 28, 31, 30, 31, 30, 31, 31,
                                        30, 31, 30, 31, 31, 29, 31, 30,
                                        31, 30, 31, 31, 30, 31, 30, 31};

void Grego::DayToFields(int32_t day, int32_t& year, int8_t& month, int8_t& dom,
                        int8_t& dow, int16_t& doy) {
  const auto date = AnyDayToCivil(day);
  year = date.year;
  month = static_cast<int8_t>(date.month - 1);
  dom = static_cast<int8_t>(date.day);
  dow = static_cast<int8_t>(DayOfWeek(day));
  doy = static_cast<int16_t>(AnyDayToYearDay(day).day);
}

bool Grego::TimeToFields(int64_t time, int32_t& year, int8_t& month,
                         int8_t& dom, int8_t& dow, int16_t& doy, int32_t& mid) {
  const auto day = DateTrunc::FloorDiv(time, MILLIS_PER_DAY);
  mid = static_cast<int32_t>(DateTrunc::FloorMod(time, MILLIS_PER_DAY));
  if (day > int64_t(std::numeric_limits<int32_t>::max()) ||
      day < int64_t(std::numeric_limits<int32_t>::min())) {
    return false;
  }
  DayToFields(static_cast<int32_t>(day), year, month, dom, dow, doy);
  return true;
}

}  // namespace duckdb::datetime
