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
#include <limits>
#include <optional>
#include <vector>

#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/remote/iceberg/expression/transform.hpp"

namespace {

using duckdb::IcebergTransform;
using duckdb::Interval;
using duckdb::Value;

struct Moment {
  int64_t micros;
  int32_t year;
  int32_t month;
  int32_t day;
  int32_t hour;
};

constexpr int64_t kDay = Interval::MICROS_PER_DAY;

constexpr Moment kMoments[] = {
  {.micros = 0, .year = 0, .month = 0, .day = 0, .hour = 0},
  {.micros = -1, .year = -1, .month = -1, .day = -1, .hour = -1},
  {.micros = -kDay, .year = -1, .month = -1, .day = -1, .hour = -24},
  {.micros = -kDay - 1, .year = -1, .month = -1, .day = -2, .hour = -25},
  {.micros = 19782 * kDay + 13 * Interval::MICROS_PER_HOUR + 999,
   .year = 54,
   .month = 649,
   .day = 19782,
   .hour = 19782 * 24 + 13},
};

void ExpectParts(const Value& value, const Moment& moment) {
  const auto& any = IcebergTransform::Identity();
  EXPECT_EQ(
    moment.year,
    duckdb::YearTransform::ApplyTransform(value, any).GetValue<int32_t>());
  EXPECT_EQ(
    moment.month,
    duckdb::MonthTransform::ApplyTransform(value, any).GetValue<int32_t>());
  EXPECT_EQ(
    moment.day,
    duckdb::DayTransform::ApplyTransform(value, any).GetValue<int32_t>());
}

void ExpectAll(const Value& value, const Moment& moment) {
  ExpectParts(value, moment);
  EXPECT_EQ(moment.hour, duckdb::HourTransform::ApplyTransform(
                           value, IcebergTransform::Identity())
                           .GetValue<int32_t>());
}

}  // namespace

TEST(IcebergTransformTest, TimestampsRoundDown) {
  for (const auto& moment : kMoments) {
    SCOPED_TRACE(moment.micros);
    ExpectAll(Value::TIMESTAMP(duckdb::timestamp_t(moment.micros)), moment);
    ExpectAll(Value::TIMESTAMPTZ(duckdb::timestamp_tz_t(moment.micros)),
              moment);
    const auto nanos = moment.micros * Interval::NANOS_PER_MICRO;
    for (const auto value : {nanos, nanos + Interval::NANOS_PER_MICRO - 1}) {
      ExpectAll(Value::TIMESTAMPNS(duckdb::timestamp_ns_t(value)), moment);
      ExpectAll(Value::TIMESTAMPTZNS(duckdb::timestamp_tz_ns_t(value)), moment);
    }
  }
}

TEST(IcebergTransformTest, InfinityIsBeyondEveryHour) {
  const auto hour = [](const Value& value) {
    return duckdb::HourTransform::ApplyTransform(value,
                                                 IcebergTransform::Identity())
      .GetValue<int32_t>();
  };
  const auto infinity = duckdb::timestamp_t::infinity();
  const auto ninfinity = duckdb::timestamp_t::ninfinity();
  EXPECT_EQ(std::numeric_limits<int32_t>::max(),
            hour(Value::TIMESTAMP(infinity)));
  EXPECT_EQ(std::numeric_limits<int32_t>::min(),
            hour(Value::TIMESTAMP(ninfinity)));
  EXPECT_EQ(std::numeric_limits<int32_t>::max(),
            hour(Value::TIMESTAMPTZ(duckdb::timestamp_tz_t(infinity.value))));
  EXPECT_EQ(std::numeric_limits<int32_t>::min(),
            hour(Value::TIMESTAMPTZ(duckdb::timestamp_tz_t(ninfinity.value))));
}

TEST(IcebergTransformTest, DatesHaveNoHours) {
  for (const auto& moment : kMoments) {
    SCOPED_TRACE(moment.day);
    ExpectParts(Value::DATE(duckdb::date_t(moment.day)), moment);
  }
  EXPECT_THROW(duckdb::HourTransform::ApplyTransform(
                 Value::DATE(duckdb::date_t(0)), IcebergTransform::Identity()),
               irs::SqlError);
  EXPECT_THROW(duckdb::YearTransform::ApplyTransform(
                 Value::INTEGER(1), IcebergTransform::Identity()),
               irs::SqlError);
}
