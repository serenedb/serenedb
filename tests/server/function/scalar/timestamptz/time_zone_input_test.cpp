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

#include <gtest/gtest.h>

#include <cstdint>

#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"

namespace duckdb {
namespace {

TEST(TimeZoneInputTest, UndatedTimesUseTheOffsetAtThatHourToday) {
  constexpr auto kZone = "Europe/Berlin";
  auto berlin = datetime::TimeZone::TryCreate(kZone);
  ASSERT_TRUE(berlin);
  constexpr int64_t kHalfHourBeforeSummerTime = 1711845000000;
  const auto today =
    ICUDateFunc::LocalToday(*berlin, kHalfHourBeforeSummerTime);
  EXPECT_EQ(today,
            Timestamp::FromDatetime(Date::FromDate(2024, 3, 31), dtime_t{0}));
  const timestamp_t noon{today.value + Time::FromTime(12, 0, 0).value};
  const timestamp_t one{today.value + Time::FromTime(1, 0, 0).value};
  int32_t offset = 0;
  ASSERT_TRUE(
    ICUDateFunc::TryGetTimeTZInputOffset(*berlin, "", noon, false, offset));
  EXPECT_EQ(offset, 2 * Interval::SECS_PER_HOUR);
  ASSERT_TRUE(
    ICUDateFunc::TryGetTimeTZInputOffset(*berlin, "", one, false, offset));
  EXPECT_EQ(offset, Interval::SECS_PER_HOUR);
  EXPECT_FALSE(
    ICUDateFunc::TryGetTimeTZInputOffset(*berlin, kZone, noon, false, offset));
  ASSERT_TRUE(
    ICUDateFunc::TryGetTimeTZInputOffset(*berlin, kZone, noon, true, offset));
  EXPECT_EQ(offset, 2 * Interval::SECS_PER_HOUR);
}

}  // namespace
}  // namespace duckdb
