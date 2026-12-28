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

#include <absl/hash/hash.h>

#include <cstdint>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/value_operations/value_operations.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/literal.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

using duckdb::Literal;
using duckdb::LiteralKind;
using duckdb::LogicalType;
using duckdb::Value;

Literal RoundTrip(const Literal& literal) {
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer::Serialize(literal, stream);
  stream.Rewind();
  duckdb::BinaryDeserializer deserializer{stream};
  deserializer.Begin();
  auto result = Literal::Deserialize(deserializer);
  deserializer.End();
  return result;
}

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
    {"-01_000_000_000_000_000_000_000", "-1000000000000000000000"},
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
  const std::vector<std::vector<std::string>> spellings = {
    {"16", "0x10", "016", "1_6", "0o20", "0b1_0000", "0X0010"},
    {"-16", "-0x10", "-016", "-1_6"},
    {"0", "00", "-0", "0x0", "-0b0"},
    {"18446744073709551615", "0xFFFF_FFFF_FFFF_FFFF"},
    {"-9223372036854775808", "-0x8000_0000_0000_0000"}};
  for (const auto& same : spellings) {
    const auto first = Literal::Number(same.front());
    for (const auto& text : same) {
      SCOPED_TRACE(text);
      const auto literal = Literal::Number(text);
      EXPECT_TRUE(literal == first);
      EXPECT_EQ(absl::HashOf(literal), absl::HashOf(first));
    }
  }
  EXPECT_FALSE(Literal::Number("16") == Literal::Number("-16"));
  EXPECT_FALSE(Literal::Number("1") == Literal::String("1"));
}

TEST(LiteralTest, NegatingANumberFlipsItsSign) {
  const std::vector<std::pair<std::string, std::string>> numbers = {
    {"0", "0"},
    {"5", "-5"},
    {"-5", "5"},
    {"0x10", "-16"},
    {"18446744073709551615", "-18446744073709551615"},
    {"1_000_000_000_000_000_000_000", "-1000000000000000000000"},
    {"-1_000_000_000_000_000_000_000", "1000000000000000000000"},
    {"0x1_0000_0000_0000_0000", "-0x1_0000_0000_0000_0000"},
    {"1.5", "-1.5"}};
  for (const auto& [text, negated] : numbers) {
    SCOPED_TRACE(text);
    const auto literal = Literal::Number(text).Negate();
    EXPECT_TRUE(literal == Literal::Number(negated));
    EXPECT_EQ(literal.ToString(), negated);
  }
}

TEST(LiteralTest, IntegerFromInt64IsTheLiteralOfItsDecimal) {
  for (const int64_t value : {int64_t{0}, int64_t{-5}, int64_t{42},
                              std::numeric_limits<int64_t>::min(),
                              std::numeric_limits<int64_t>::max()}) {
    SCOPED_TRACE(value);
    const auto literal = Literal::Integer(value);
    EXPECT_TRUE(literal == Literal::Number(std::to_string(value)));
    EXPECT_EQ(literal.ToString(), std::to_string(value));
    int64_t result = 1;
    EXPECT_TRUE(literal.TryGetInt64(result));
    EXPECT_EQ(result, value);
  }
}

TEST(LiteralTest, IntegerIsStoredInDecimalAndReadBackFromAnySpelling) {
  const std::vector<std::pair<std::string, std::string>> integers = {
    {"0x10", "16"},
    {"-0x10", "-16"},
    {"1_000", "1000"},
    {"016", "16"},
    {"-0", "0"},
    {"0x1_0000_0000_0000_0000", "0x1_0000_0000_0000_0000"},
    {"1_000_000_000_000_000_000_000", "1000000000000000000000"}};
  for (const auto& [text, decimal] : integers) {
    SCOPED_TRACE(text);
    EXPECT_TRUE(RoundTrip(Literal::Number(text)) == Literal::Number(text));
    const auto stored = RoundTrip(Literal(LiteralKind::INTEGER, text));
    EXPECT_TRUE(stored == Literal::Number(text));
    EXPECT_EQ(stored.ToString(), decimal);
  }
  EXPECT_TRUE(RoundTrip(Literal::Number("1.5")) == Literal::Number("1.5"));
  EXPECT_TRUE(RoundTrip(Literal::String("16")) == Literal::String("16"));
}

TEST(LiteralTest, LiteralsOfDifferentKindsOrSizesAreNotEqual) {
  const auto small = Literal::Number("16");
  const auto wide = Literal::Number("0x1_0000_0000_0000_0000");
  EXPECT_TRUE(small != Literal::String("16"));
  EXPECT_TRUE(small != Literal::Number("16.0"));
  EXPECT_TRUE(small != wide);
  EXPECT_TRUE(wide != small);
  EXPECT_TRUE(Literal::Null() != Literal::Boolean(false));
}

TEST(LiteralTest, AssignmentKeepsTheValueOrTheText) {
  auto literal = Literal::Number("16");
  auto& same = literal;
  literal = std::move(same);
  EXPECT_TRUE(literal == Literal::Number("16"));
  literal = Literal::String("a string longer than the inline buffer holds");
  EXPECT_EQ(literal.text, "a string longer than the inline buffer holds");
  auto& same_text = literal;
  literal = std::move(same_text);
  EXPECT_EQ(literal.text, "a string longer than the inline buffer holds");
  const auto copy = literal;
  literal = Literal::Number("-0x10");
  EXPECT_EQ(literal.ToString(), "-16");
  literal = copy;
  EXPECT_TRUE(literal == copy);
}

TEST(LiteralTest, CopiedConstantHoldsTheSameLiteral) {
  auto number = duckdb::ConstantExpression::Number("-0x10");
  number->SetAlias(duckdb::Identifier{"n"});
  const auto number_copy = number->Copy();
  EXPECT_TRUE(number_copy->Equals(*number));
  EXPECT_EQ(number_copy->GetAlias(), number->GetAlias());
  EXPECT_EQ(number_copy->ToString(), "-16");
  const auto text = duckdb::ConstantExpression::String(
    "a string longer than the inline buffer holds");
  const auto text_copy = text->Copy();
  EXPECT_TRUE(text_copy->Equals(*text));
  EXPECT_EQ(irs::utils::downCast<duckdb::ConstantExpression>(*text_copy)
              .GetLiteral()
              .text,
            "a string longer than the inline buffer holds");
}

}  // namespace
