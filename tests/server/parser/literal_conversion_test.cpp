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

#include <absl/cleanup/cleanup.h>
#include <absl/hash/hash.h>
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <limits>
#include <string>
#include <string_view>

#include "iresearch/types/value.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/literal.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/engine_context.hpp"

namespace {

using duckdb::ConstantExpression;
using duckdb::Literal;
using duckdb::LiteralKind;
using duckdb::Parser;
using duckdb::Value;
using irs::utils::downCast;

void CheckLiteralValue(const Value& actual, const Value& expected) {
  ASSERT_EQ(actual.type(), expected.type())
    << actual.type().ToString() << " vs " << expected.type().ToString();
  EXPECT_FALSE(duckdb::ValueOperations::DistinctFrom(actual, expected))
    << actual.ToSQLString() << " vs " << expected.ToSQLString();
}

void CheckParsedConstant(std::string_view sql, const Value& value) {
  SCOPED_TRACE(sql);
  const auto expressions = Parser::GetBuiltinParser().ParseExpressionList(sql);
  ASSERT_EQ(expressions.size(), 1);
  ASSERT_EQ(expressions.front()->GetExpressionClass(),
            duckdb::ExpressionClass::CONSTANT);
  CheckLiteralValue(
    value,
    downCast<ConstantExpression>(*expressions.front()).GetLiteral().ToValue());
}

TEST(LiteralConversionTest, ExpressionsPreserveVariantPayloadsAndSignedZero) {
  duckdb::Connection connection;
  // IEEE division makes the two signs of zero yield opposite infinities.
  const auto result = connection.Query("SET ieee_floating_point_ops = true");
  ASSERT_FALSE(result->HasError()) << result->GetError();

  // Client results convert VARIANT to JSON, losing the original payload types.
  auto& context = *connection.context;
  Parser parser{context};
  const auto evaluate = [&](std::string_view sql) {
    sdb::test::BeginStatement(context);
    absl::Cleanup rollback = [&] { connection.Rollback(); };
    auto expression = parser.ParseSingleExpression(sql);
    auto binder = duckdb::Binder::CreateBinder(context);
    duckdb::ConstantBinder constants{*binder, context, "test"};
    const auto bound = constants.Bind(expression);
    return duckdb::ExpressionExecutor::EvaluateScalar(context, *bound, true);
  };
  const auto check_true = [&](std::string_view sql) {
    SCOPED_TRACE(sql);
    const auto test = connection.Query(sql);
    ASSERT_FALSE(test->HasError()) << test->GetError();
    ASSERT_EQ(test->RowCount(), 1);
    EXPECT_EQ(test->Collection().GetValue(0, 0), Value::BOOLEAN(true));
  };

  constexpr std::string_view kExpressions[] = {
    "'hello'::VARIANT",
    "7::SMALLINT::VARIANT",
    "{'x': 7::SMALLINT::VARIANT}::VARIANT",
    "[7::SMALLINT::VARIANT, 'x'::VARIANT]::VARIANT",
    "'-0.0'::FLOAT",
    "'-0.0'::DOUBLE",
    "'-0.0'::FLOAT::VARIANT",
    "'-0.0'::DOUBLE::VARIANT",
    "{'a': [{'b': 1::SMALLINT, 'c': 2::TINYINT, 'a': 3}], 'b': 4, 'c': "
    "5}::VARIANT",
    "{'a': [7::SMALLINT::VARIANT, {'b': 2::TINYINT, 'a': "
    "3}::VARIANT]}::VARIANT",
  };
  for (const auto sql : kExpressions) {
    SCOPED_TRACE(sql);
    const auto original = evaluate(sql);
    const auto rendered = ConstantExpression::FromValue(original)->ToString();
    SCOPED_TRACE(rendered);
    CheckLiteralValue(evaluate(rendered), original);
    if (sql.ends_with("::VARIANT")) {
      ASSERT_EQ(original.type().id(), duckdb::LogicalTypeId::VARIANT);
      check_true(absl::StrCat("SELECT variant_typeof(", sql,
                              ") = variant_typeof(", rendered, ")"));
      check_true(absl::StrCat("SELECT variant_extract_string(", sql,
                              ", '') = variant_extract_string(", rendered,
                              ", '')"));
    }
    if (sql.contains("-0.0")) {
      check_true(absl::StrCat("SELECT 1.0 / (", sql, ")::DOUBLE = 1.0 / (",
                              rendered, ")::DOUBLE"));
    }
  }
}

TEST(LiteralConversionTest, NumbersMatchParserTypesAndValues) {
  constexpr std::string_view kNumbers[] = {
    "0",
    "1",
    "-1",
    "2147483647",
    "2147483648",
    "-2147483648",
    "-2147483649",
    "9223372036854775807",
    "9223372036854775808",
    "-9223372036854775808",
    "-9223372036854775809",
    "170141183460469231731687303715884105727",
    "170141183460469231731687303715884105728",
    "-170141183460469231731687303715884105728",
    "340282366920938463463374607431768211455",
    "340282366920938463463374607431768211456",
    "123456789012345678901234567890123456789012345678901234567890",
    "1_000",
    "1_000_000",
    "1.5",
    "-1.5",
    "0.5",
    ".5",
    "1.",
    "1.50",
    "1_000.5",
    "1.000_5",
    "123456789012345678.123456789012345678",
    "1234567890123456789012345678901234567.89",
    "12345678901234567890123456789012345678.9",
    "123456789012345678901234567890123456789.0",
    "1e3",
    "1E3",
    "1.5e3",
    "1e-3",
    "-1e3",
  };
  for (const auto text : kNumbers) {
    SCOPED_TRACE(text);
    const auto literal = Literal::Number(text);
    const auto value = literal.ToValue();
    CheckParsedConstant(text, value);
    const auto rendered = literal.ToString();
    if (text == "1_000" || text == "1_000_000") {
      // Only text-backed integers retain separators. IntegerIsWrittenInDecimal
      // already checks the decimal spelling of both compact integers.
      const Literal spelled{LiteralKind::INTEGER, std::string{text}};
      EXPECT_EQ(spelled.ToString(), text);
      CheckLiteralValue(spelled.ToValue(), value);
    } else {
      EXPECT_EQ(rendered, text);
    }
    CheckLiteralValue(Literal::Number(rendered).ToValue(), value);
  }
}

TEST(LiteralConversionTest, LiteralKinds) {
  for (const auto text : {"42", "-42", "4_2"}) {
    EXPECT_EQ(Literal::Number(text).kind, LiteralKind::INTEGER) << text;
  }
  for (const auto text : {"4.2", "4e2", "4E2"}) {
    EXPECT_EQ(Literal::Number(text).kind, LiteralKind::NUMERIC) << text;
  }
  int64_t value;
  ASSERT_TRUE(Literal::Number("42").TryGetInt64(value));
  EXPECT_EQ(value, 42);
  ASSERT_TRUE(Literal::Number("-9223372036854775808").TryGetInt64(value));
  EXPECT_EQ(value, std::numeric_limits<int64_t>::min());
  EXPECT_FALSE(Literal::Number("9223372036854775808").TryGetInt64(value));
  EXPECT_FALSE(Literal::Number("4.2").TryGetInt64(value));
  EXPECT_FALSE(Literal::String("42").TryGetInt64(value));

  // Compact integers store a magnitude in place of text. Both forms must
  // gain or lose exactly one minus sign.
  EXPECT_EQ(Literal::Number("42").Negate().ToString(), "-42");
  EXPECT_EQ(Literal::Number("-42").Negate().ToString(), "42");
  const auto negative = Literal{LiteralKind::INTEGER, "42"}.Negate();
  const auto positive = Literal{LiteralKind::INTEGER, "-42"}.Negate();
  ASSERT_FALSE(negative.holds_magnitude);
  ASSERT_FALSE(positive.holds_magnitude);
  EXPECT_EQ(negative.text, "-42");
  EXPECT_EQ(positive.text, "42");
  const auto decimal = Literal::Number("4.2").Negate();
  ASSERT_EQ(decimal.kind, LiteralKind::NUMERIC);
  ASSERT_FALSE(decimal.holds_magnitude);
  EXPECT_EQ(decimal.text, "-4.2");

  const auto null = Literal::Null();
  EXPECT_TRUE(null.IsNull());
  EXPECT_TRUE(null.ToValue().IsNull());
  EXPECT_EQ(null.ToString(), "NULL");
  for (const bool flag : {true, false}) {
    const auto literal = Literal::Boolean(flag);
    CheckLiteralValue(literal.ToValue(), Value::BOOLEAN(flag));
    EXPECT_EQ(literal.ToString(), flag ? "true" : "false");
  }
  CheckLiteralValue(Literal::Integer(-7).ToValue(), Value::INTEGER(-7));
}

TEST(LiteralConversionTest, StringsHexAndBits) {
  const auto quoted = Literal::String("it's");
  CheckLiteralValue(quoted.ToValue(), Value{"it's"});
  EXPECT_EQ(quoted.ToString(), "'it''s'");
  const auto empty = Literal::String("");
  CheckLiteralValue(empty.ToValue(), Value{""});
  EXPECT_EQ(empty.ToString(), "''");

  CheckParsedConstant("X'FF00ab'", Literal::Hex("FF00ab").ToValue());
  CheckParsedConstant("X''", Literal::Hex("").ToValue());
  EXPECT_EQ(Literal::Hex("FF").ToString(), "X'FF'");
  EXPECT_THROW(Literal::Hex("F"), irs::InvalidTextRepresentation);
  EXPECT_THROW(Literal::Hex("GG"), irs::InvalidTextRepresentation);

  const auto bits = Literal::Bit("0101");
  const auto value = bits.ToValue();
  CheckParsedConstant("B'0101'", value);
  EXPECT_EQ(value.type(), duckdb::LogicalType::BIT);
  EXPECT_EQ(value.ToString(), "0101");
  EXPECT_EQ(bits.ToString(), "B'0101'");
  EXPECT_THROW(Literal::Bit("012"), irs::InvalidTextRepresentation);
}

TEST(LiteralConversionTest, EqualityAndHashing) {
  const auto one = Literal::Number("1");
  const auto same = Literal::Number("1");
  EXPECT_EQ(one, same);
  const auto hash = absl::HashOf(one);
  EXPECT_EQ(hash, absl::HashOf(same));
  EXPECT_NE(hash, absl::HashOf(Literal::String("1")));

  // A leading zero distinguishes stored spellings. Compact integers compare
  // and hash by value.
  const Literal spelled{LiteralKind::INTEGER, "1"};
  EXPECT_NE(spelled, Literal(LiteralKind::INTEGER, "01"));
  EXPECT_NE(spelled, Literal::String("1"));
  const auto padded = Literal::Number("01");
  EXPECT_EQ(one, padded);
  EXPECT_EQ(hash, absl::HashOf(padded));

  EXPECT_EQ(Literal::Null(), Literal::Null());
  EXPECT_NE(Literal{}, Literal::Null());
}

}  // namespace
