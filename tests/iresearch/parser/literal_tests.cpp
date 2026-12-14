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

#include <iresearch/common/types/value.hpp>
#include <iresearch/common/value_operations/value_operations.hpp>
#include <iresearch/parser/literal.hpp>
#include <string>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

using duckdb::Literal;
using duckdb::LiteralKind;
using duckdb::LogicalType;
using duckdb::Value;

TEST(LiteralTest, IntegerBindsToTheFirstTypeThatHoldsIt) {
  struct IntegerLiteral {
    const char* text;
    const char* value;
    LogicalType type;
  };
  const std::vector<IntegerLiteral> integers = {
    {"0", "0", LogicalType::INTEGER},
    {"-0", "0", LogicalType::INTEGER},
    {"2_147_483_647", "2147483647", LogicalType::INTEGER},
    {"-2147483648", "-2147483648", LogicalType::INTEGER},
    {"2147483648", "2147483648", LogicalType::BIGINT},
    {"-2147483649", "-2147483649", LogicalType::BIGINT},
    {"9223372036854775807", "9223372036854775807", LogicalType::BIGINT},
    {"-9223372036854775808", "-9223372036854775808", LogicalType::BIGINT},
    {"-0x8000_0000", "-2147483648", LogicalType::INTEGER},
    {"9223372036854775808", "9223372036854775808", LogicalType::HUGEINT},
    {"-9223372036854775809", "-9223372036854775809", LogicalType::HUGEINT},
    {"18446744073709551615", "18446744073709551615", LogicalType::HUGEINT},
    {"-18446744073709551615", "-18446744073709551615", LogicalType::HUGEINT},
    {"-0x8000_0000_0000_0001", "-9223372036854775809", LogicalType::HUGEINT},
    {"1_000_000_000_000_000_000_000", "1000000000000000000000",
     LogicalType::HUGEINT},
    {"340282366920938463463374607431768211455",
     "340282366920938463463374607431768211455", LogicalType::UHUGEINT},
    {"1_000_000_000_000_000_000_000_000_000_000_000_000_001",
     "1000000000000000000000000000000000000001", LogicalType::BIGNUM}};
  for (const auto& integer : integers) {
    SCOPED_TRACE(integer.text);
    const auto actual = Literal::Number(integer.text).ToValue();
    const auto expected = Value(integer.value).DefaultCastAs(integer.type);
    EXPECT_EQ(actual.type().ToString(), expected.type().ToString());
    EXPECT_FALSE(duckdb::ValueOperations::DistinctFrom(actual, expected))
      << actual.ToSQLString() << " vs " << expected.ToSQLString();
  }
}

TEST(LiteralTest, IntegerStoredWithItsSpellingBindsLikeItsDecimal) {
  struct IntegerLiteral {
    const char* text;
    const char* value;
    LogicalType type;
  };
  const std::vector<IntegerLiteral> integers = {
    {"1_000", "1000", LogicalType::INTEGER},
    {"-1_000", "-1000", LogicalType::INTEGER},
    {"016", "16", LogicalType::INTEGER},
    {"0x10", "16", LogicalType::INTEGER},
    {"1_000_000_000_000", "1000000000000", LogicalType::BIGINT},
    {"9_223_372_036_854_775_807", "9223372036854775807", LogicalType::BIGINT},
    {"-9_223_372_036_854_775_808", "-9223372036854775808", LogicalType::BIGINT},
    {"18_446_744_073_709_551_615", "18446744073709551615",
     LogicalType::HUGEINT},
    {"18_446_744_073_709_551_616", "18446744073709551616",
     LogicalType::HUGEINT},
    {"1_000_000_000_000_000_000_000_000_000_000_000_000_001",
     "1000000000000000000000000000000000000001", LogicalType::BIGNUM}};
  for (const auto& integer : integers) {
    SCOPED_TRACE(integer.text);
    const auto actual = Literal(LiteralKind::INTEGER, integer.text).ToValue();
    const auto expected = Value(integer.value).DefaultCastAs(integer.type);
    EXPECT_EQ(actual.type().ToString(), expected.type().ToString());
    EXPECT_FALSE(duckdb::ValueOperations::DistinctFrom(actual, expected))
      << actual.ToSQLString() << " vs " << expected.ToSQLString();
  }
  int64_t position = 0;
  EXPECT_TRUE(Literal(LiteralKind::INTEGER, "1_0").TryGetInt64(position));
  EXPECT_EQ(position, 10);
  EXPECT_TRUE(Literal(LiteralKind::INTEGER, "-0x1_0").TryGetInt64(position));
  EXPECT_EQ(position, -16);
  EXPECT_FALSE(Literal(LiteralKind::INTEGER, "9_223_372_036_854_775_808")
                 .TryGetInt64(position));
  EXPECT_FALSE(Literal(LiteralKind::INTEGER, "12a").TryGetInt64(position));
  EXPECT_FALSE(Literal(LiteralKind::INTEGER, "1234567890123456789a")
                 .TryGetInt64(position));
}

TEST(LiteralTest, IntegerIsWrittenInDecimal) {
  const std::vector<std::pair<std::string, std::string>> integers = {
    {"1_000", "1000"},
    {"1_000_000", "1000000"},
    {"016", "16"},
    {"00", "0"},
    {"0x10", "16"},
    {"0X1e", "30"},
    {"0o2_0", "16"},
    {"0b1_0000", "16"},
    {"0x9aBcDeF0", "2596069104"},
    {"0x0123456789abcdEF", "81985529216486895"},
    {"0x1234567_89", "4886718345"},
    {"0x12345678_9ABCDEF0", "1311768467463790320"},
    {"0x123456789", "4886718345"},
    {"0xFFFF_FFFF_FFFF_FFFF", "18446744073709551615"},
    {"0x0", "0"},
    {"0x0000_0000_0000_0000_0010", "16"},
    {"018446744073709551616", "18446744073709551616"},
    {"1_000_000_000_000_000_000_000_000_000_000_000_000_001",
     "1000000000000000000000000000000000000001"}};
  for (const auto& [text, decimal] : integers) {
    SCOPED_TRACE(text);
    const auto literal = Literal::Number(text);
    EXPECT_EQ(literal.kind, LiteralKind::INTEGER);
    EXPECT_EQ(literal.ToString(), decimal);
  }
}

TEST(LiteralTest, IntegerSpellingsOfOneValueAreEqual) {
  EXPECT_TRUE(Literal::Number("16") == Literal::Number("0x10"));
  EXPECT_EQ(Literal::Number("16").Hash(), Literal::Number("0x10").Hash());
  EXPECT_TRUE(Literal::Number("1") == Literal::Number("01"));
  EXPECT_FALSE(Literal::Number("1") == Literal::String("1"));
}

}  // namespace
