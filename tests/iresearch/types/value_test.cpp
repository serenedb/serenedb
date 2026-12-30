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

#include <limits>
#include <string_view>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception.hpp"

namespace {

using namespace duckdb;  // NOLINT

TEST(ValueTest, IntegralValuesKeepTheirWholeRange) {
  constexpr auto kLargest = std::numeric_limits<uint64_t>::max();
  EXPECT_EQ(IntegralValue::Get(Value::UBIGINT(kLargest)),
            Hugeint::Convert(kLargest));
  EXPECT_EQ(IntegralValue::Get(Value::TINYINT(-128)), hugeint_t(-128));
  EXPECT_EQ(IntegralValue::Get(Value::DATE(date_t(-7))), hugeint_t(-7));
  EXPECT_EQ(IntegralValue::Get(Value::DECIMAL(int64_t{-1234}, 4, 2)),
            hugeint_t(-1234));
}

TEST(ValueTest, IntegralValuesOfTheLimitsOfEveryType) {
  struct Limits {
    LogicalType type;
    std::string_view min;
    std::string_view max;
  };
  const Limits limits[] = {
    {LogicalType::TINYINT, "-128", "127"},
    {LogicalType::SMALLINT, "-32768", "32767"},
    {LogicalType::INTEGER, "-2147483648", "2147483647"},
    {LogicalType::BIGINT, "-9223372036854775808", "9223372036854775807"},
    {LogicalType::HUGEINT, "-170141183460469231731687303715884105728",
     "170141183460469231731687303715884105727"},
    {LogicalType::UTINYINT, "0", "255"},
    {LogicalType::USMALLINT, "0", "65535"},
    {LogicalType::UINTEGER, "0", "4294967295"},
    {LogicalType::UBIGINT, "0", "18446744073709551615"},
    {LogicalType::DECIMAL(4, 1), "-9999", "9999"},
    {LogicalType::DECIMAL(38, 10), "-99999999999999999999999999999999999999",
     "99999999999999999999999999999999999999"},
  };
  for (const auto& [type, min, max] : limits) {
    EXPECT_EQ(IntegralValue::Get(Value::MinimumValue(type)).ToString(), min)
      << type.ToString();
    EXPECT_EQ(IntegralValue::Get(Value::MaximumValue(type)).ToString(), max)
      << type.ToString();
  }
}

TEST(ValueTest, StoredNumbersOfTemporalTypes) {
  EXPECT_EQ(Value::DATE(date_t(17)).GetValue<int32_t>(), 17);
  EXPECT_EQ(Value::TIME(dtime_t(18)).GetValue<int64_t>(), 18);
  EXPECT_EQ(Value::TIMESTAMPSEC(timestamp_sec_t(19)).GetValue<int64_t>(), 19);
  EXPECT_EQ(Value::TIMESTAMPTZNS(timestamp_tz_ns_t(20)).GetValue<int64_t>(),
            20);
  EXPECT_THROW(Value(LogicalType::DATE).GetValue<int32_t>(),
               irs::InternalError);
}

TEST(ValueTest, BoundsOfEveryKind) {
  const auto text = [](const Value& value) { return value.ToString(); };
  EXPECT_EQ(text(Value::MinimumValue(LogicalType::BOOLEAN)), "false");
  EXPECT_EQ(text(Value::MaximumValue(LogicalType::DECIMAL(4, 2))), "99.99");
  EXPECT_EQ(text(Value::MinimumValue(LogicalType::DECIMAL(4, 2))), "-99.99");
  EXPECT_EQ(text(Value::MaximumValue(LogicalType::TIME)), "24:00:00");
  EXPECT_EQ(text(Value::MaximumValue(LogicalType::TIME_TZ)),
            "24:00:00-15:59:59");
  EXPECT_EQ(Value::MaximumValue(LogicalType::TIMESTAMP_S).GetValue<int64_t>(),
            Value::MaximumValue(LogicalType::TIMESTAMP).GetValue<int64_t>() /
              1'000'000);
  EXPECT_EQ(text(Value::NegativeInfinity(LogicalType::DATE)), "-infinity");
  EXPECT_THROW(Value::Infinity(LogicalType::INTEGER), irs::InternalError);
}

TEST(ValueTest, NumericGivesTheTypeItIsAskedFor) {
  for (const auto& type :
       {LogicalType(LogicalType::TINYINT), LogicalType(LogicalType::UHUGEINT),
        LogicalType(LogicalType::DOUBLE), LogicalType::DECIMAL(18, 3),
        LogicalType(LogicalType::TIMESTAMP_NS)}) {
    const auto value = Value::Numeric(type, int64_t{5});
    EXPECT_EQ(value.type(), type);
    EXPECT_FALSE(value.IsNull());
  }
  EXPECT_THROW(Value::Numeric(LogicalType::UBIGINT, int64_t{-1}),
               irs::InternalError);
  EXPECT_THROW(Value::Numeric(LogicalType::TIME_TZ, int64_t{1}),
               irs::InternalError);
}

}  // namespace
