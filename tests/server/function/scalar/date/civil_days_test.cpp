////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2027 SereneDB GmbH, Berlin, Germany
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

#include <gtest/gtest.h>

#include <cstdint>

#include "iresearch/types/civil.hpp"
#include "server/function/scalar/date/civil_days.hpp"

namespace {

using namespace irs::civil;

TEST(CivilDaysTest, EveryDayOfFourDigitYearsIsSplit) {
  for (int32_t day = kFirstDay - 3; day <= kLastDay + 3; ++day) {
    const auto expected = duckdb::AnyDayToCivil(day);
    const auto expected_year = duckdb::AnyDayToYearDay(day);
    const FourDigitDay split{static_cast<uint32_t>(day) + kEpochDay};
    const auto year = split.YearDay();
    ASSERT_TRUE(split.Month() == static_cast<uint32_t>(expected.month) &&
                split.Day() == static_cast<uint32_t>(expected.day) &&
                year.year == static_cast<uint32_t>(expected_year.year) &&
                year.day == static_cast<uint32_t>(expected_year.day))
      << day;
  }
}

}  // namespace
