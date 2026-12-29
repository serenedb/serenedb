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

#include <string_view>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::IntegralValue;
using duckdb::LogicalType;
using duckdb::Value;

TEST(IntegralValueTest, GivesTheLimitsOfEveryType) {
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

}  // namespace
