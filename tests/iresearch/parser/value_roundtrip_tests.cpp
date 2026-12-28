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
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <iresearch/common/string_util.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/value_operations/value_operations.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression_binder/constant_binder.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::ConstantExpression;
using duckdb::LogicalType;
using duckdb::Value;
using irs::utils::downCast;

void ExpectSameValue(const Value& actual, const Value& expected) {
  ASSERT_EQ(actual.type(), expected.type())
    << actual.type().ToString() << " vs " << expected.type().ToString();
  EXPECT_FALSE(duckdb::ValueOperations::DistinctFrom(actual, expected))
    << actual.ToSQLString() << " vs " << expected.ToSQLString();
  EXPECT_TRUE(actual.type().EqualsIncludingCollation(expected.type()));
}

class ValueRoundTripTest : public ::testing::Test {
 protected:
  Value Eval(std::unique_ptr<duckdb::ParsedExpression> expression) {
    tests::BeginStatement(*_connection.context);
    absl::Cleanup rollback = [this] { _connection.Rollback(); };
    auto& context = *_connection.context;
    auto binder = duckdb::Binder::CreateBinder(context);
    duckdb::ConstantBinder constants{*binder, context, "test"};
    const auto bound = constants.Bind(expression);
    return duckdb::ExpressionExecutor::EvaluateScalar(context, *bound, true);
  }

  Value Eval(std::string_view sql) {
    // SELECT results convert VARIANT to JSON and UNION to VARCHAR for clients.
    // Round trips need the value and type before that conversion.
    return Eval(
      duckdb::Parser{*_connection.context}.ParseSingleExpression(sql));
  }

  void CheckExpression(const Value& original) {
    const auto parsed = ConstantExpression::FromValue(original);
    const auto sql = parsed->ToString();
    SCOPED_TRACE(sql);
    ExpectSameValue(Eval(parsed->Copy()), original);
    ExpectSameValue(Eval(sql), original);
  }

  void CheckExpressions(std::span<const std::string_view> expressions) {
    for (auto expression : expressions) {
      SCOPED_TRACE(expression);
      EXPECT_NO_THROW(CheckExpression(Eval(expression)));
    }
  }

  Value VariantProperty(std::string_view function, std::string_view sql,
                        std::string_view path = {}) {
    return Eval(absl::StrCat(function, "((", sql, ")", path, ")"));
  }

  std::string CheckVariant(std::string_view expression) {
    const auto original = Eval(expression);
    auto rendered = original.ToSQLString();
    SCOPED_TRACE(rendered);
    EXPECT_EQ(Eval(rendered).type(), original.type());
    EXPECT_EQ(Eval(absl::StrCat("(", expression, ") IS NOT DISTINCT FROM (",
                                rendered, ")")),
              Value::BOOLEAN(true));
    EXPECT_EQ(VariantProperty("variant_typeof", expression),
              VariantProperty("variant_typeof", rendered));
    return rendered;
  }

  duckdb::Connection _connection;
};

TEST_F(ValueRoundTripTest, RendersOnlyExactLiteralsWithoutCasts) {
  const auto check = [](const Value& value, std::string_view expected) {
    EXPECT_EQ(ConstantExpression::FromValue(value)->ToString(), expected);
  };
  check(Value::INTEGER(5), "5");
  check(Value::INTEGER(-5), "-5");
  check(Value::BIGINT(5), "CAST(5 AS bigint)");
  check(Value::BIGINT(std::numeric_limits<int64_t>::min()),
        "-9223372036854775808");
  check(Value::TINYINT(5), "CAST(5 AS tinyint)");
  check(Value::UBIGINT(5), "CAST(5 AS ubigint)");
  check(Value::BOOLEAN(true), "true");
  check(Value{"it's"}, "'it''s'");
  check(Value(), "NULL");
  check(Value{LogicalType::DATE}, "CAST(NULL AS date)");
  check(Value::DOUBLE(1.5), "CAST(1.5 AS double)");
  check(Value::DATE(duckdb::date_t::epoch()), "CAST('1970-01-01' AS date)");
  check(Value::BLOB_RAW(std::string_view{"\x00\xff", 2}), "X'00FF'");
  check(Value::BIT("0101"), "B'0101'");
  // SereneDB identifies built-ins in the expression tree, so their SQL
  // needs no DuckDB "system".main catalog qualification.
  check(Value::LIST(LogicalType::INTEGER, {}),
        "CAST(list_value() AS integer[])");
  check(
    Value::LIST(LogicalType::INTEGER, {Value::INTEGER(1), Value::INTEGER(2)}),
    "list_value(1, 2)");
  check(Value::STRUCT({{"a", Value::INTEGER(1)}, {"b", Value{"x"}}}),
        "struct_pack(a := 1, b := 'x')");
}

TEST_F(ValueRoundTripTest, ScalarExpressions) {
  constexpr std::string_view kExpressions[] = {
    "NULL",
    "NULL::INTEGER",
    "TRUE",
    "42",
    "-42",
    "42::TINYINT",
    "42::SMALLINT",
    "42::BIGINT",
    "42::UTINYINT",
    "42::UINTEGER",
    "42::UBIGINT",
    "42::HUGEINT",
    "42::UHUGEINT",
    "9223372036854775808",
    "-170141183460469231731687303715884105728",
    "123456789012345678901234567890123456789012345678901234567890",
    "1.50",
    "1.50::DECIMAL(18,2)",
    "-1.5::DECIMAL(4,1)",
    "1.5::FLOAT",
    "1.5::DOUBLE",
    "1e100",
    "'inf'::DOUBLE",
    "'-inf'::FLOAT",
    "'nan'::DOUBLE",
    "'hello'",
    "''",
    "'it''s'",
    "'a\nb'",
    // SereneDB uses PostgreSQL bytea input. X literals keep both bytes.
    "X'AA00'",
    "''::BLOB",
    "'0101'::BIT",
    "B'110010'",
    "''::BIT",
    "DATE '2020-01-02'",
    "TIME '12:34:56.789'",
    "TIMESTAMP '2020-01-02 12:34:56.789'",
    "TIMESTAMP_NS '2020-01-02 12:34:56.789123456'",
    "INTERVAL '1 day 2 hours'",
    "to_months(-2147483648)+to_days(-2147483648)+to_microseconds(-"
    "9223372036854775808)",
    "'POINT ZM(1.25 -2.5 3.75 4.5)'::GEOMETRY('OGC:CRS84')",
    "NULL::GEOMETRY('OGC:CRS84')",
    "'5ecb6a72-1fc3-4b5f-9d8a-0d3a4b5c6d7e'::UUID",
    "'a'::ENUM('a', 'b')",
    "'{\"a\": 1}'::JSON",
  };
  CheckExpressions(kExpressions);
}

TEST_F(ValueRoundTripTest, PointerExpressions) {
  for (auto address : {uintptr_t{0}, uintptr_t{42}, uintptr_t{1} << 40,
                       std::numeric_limits<uintptr_t>::max()}) {
    SCOPED_TRACE(address);
    const auto original = Value::POINTER(address);
    const auto parsed = ConstantExpression::FromValue(original);
    ASSERT_EQ(parsed->GetExpressionClass(), duckdb::ExpressionClass::CONSTANT);
    EXPECT_EQ(downCast<ConstantExpression>(*parsed).GetLiteral().kind,
              duckdb::LiteralKind::POINTER);
    ExpectSameValue(Eval(parsed->Copy()), original);
    EXPECT_EQ(parsed->ToString(), original.ToString());
  }
}

TEST_F(ValueRoundTripTest, NestedExpressions) {
  constexpr std::string_view kExpressions[] = {
    "[1, 2, 3]",
    "[]::INTEGER[]",
    "[NULL]::INTEGER[]",
    "['a', NULL]",
    "[[1], [], [2, 3]]",
    "[1, 2]::BIGINT[]",
    "[1, 2, 3]::INTEGER[3]",
    "[[1, 2], [3, 4]]::INTEGER[2][2]",
    "{'a': 1, 'b': 'x'}",
    "{'a': NULL}::STRUCT(a INTEGER)",
    "{'it''s': 1}",
    "{'a': {'b': [1, 2]}}",
    "row(1, 'x')",
    "(1,)",
    "MAP {'a': 1, 'b': 2}",
    "MAP {}::MAP(VARCHAR, INTEGER)",
    "MAP {1: [1, 2]}",
    "union_value(num := 42)::UNION(num INTEGER, str VARCHAR)",
    "union_value(str := 'x')::UNION(num INTEGER, str VARCHAR)",
    "NULL::STRUCT(a INTEGER)",
    "NULL::INTEGER[]",
    "NULL::MAP(VARCHAR, INTEGER)",
    "'A' COLLATE nocase",
    "['A' COLLATE nocase, NULL]",
    "CASE WHEN false THEN ['A' COLLATE nocase] ELSE [] END",
    "CASE WHEN false THEN {'s': 'A' COLLATE nocase} ELSE NULL END",
    "CASE WHEN false THEN map([1], ['A' COLLATE nocase]) ELSE NULL END",
    "get_type(['A' COLLATE nocase])",
    "[get_type(42), NULL]",
  };
  CheckExpressions(kExpressions);

  // The aggregate needs a query because a constant cannot contain a subquery.
  auto state =
    _connection.Query("SELECT sum(i) EXPORT_STATE FROM range(3) t(i)");
  ASSERT_FALSE(state->HasError()) << state->GetError();
  CheckExpression(state->Collection().GetValue(0, 0));

  CheckExpression(Value::ARRAY(LogicalType::VARCHAR, {Value{"A"}})
                    .WithType(LogicalType::ARRAY(
                      LogicalType::VARCHAR_COLLATION("nocase"), 1)));
}

TEST_F(ValueRoundTripTest, BinarySQLLiterals) {
  for (auto bytes : {std::string_view{}, std::string_view{"foo"},
                     std::string_view{"a\0b", 3}, std::string_view{"a'b"},
                     std::string_view{"\\x41"}, std::string_view{"\xAA\xFF"},
                     std::string_view{"\0ab", 3}}) {
    const auto value = Value::BLOB_RAW(bytes);
    const auto sql = value.ToSQLString();
    SCOPED_TRACE(sql);
    EXPECT_NO_THROW(ExpectSameValue(Eval(sql), value));
  }
}

TEST_F(ValueRoundTripTest, NestedSQLValuesAndBits) {
  constexpr std::string_view kExpressions[] = {
    "MAP {'a': 'b', 'c': 'd'}",
    "MAP {1: 10, 2: 20}",
    "MAP {}::MAP(VARCHAR, VARCHAR)",
    "MAP {'a': MAP {'b': 1}}",
    "MAP {'a': [1, 2, 3]}",
    "MAP {'a': {'x': 1, 'y': 2}}",
    "MAP {'k': NULL}::MAP(VARCHAR, VARCHAR)",
    "MAP {'it''s': 'a''b'}",
    "MAP {1::SMALLINT: 2::SMALLINT}",
    "{'it''s': 42}",
    "'101'::BIT",
    "union_value(i := 42::SMALLINT)::UNION(i SMALLINT, s VARCHAR)",
    "[1::SMALLINT::VARIANT,'x'::VARIANT]",
    "{'v': 7::SMALLINT::VARIANT}",
    "MAP {'v': 7::SMALLINT::VARIANT}",
    "union_value(v := 7::SMALLINT::VARIANT)",
  };
  for (auto expression : kExpressions) {
    SCOPED_TRACE(expression);
    const auto original = Eval(expression);
    const auto sql = original.ToSQLString();
    SCOPED_TRACE(sql);
    const auto rebound = Eval(sql);
    EXPECT_EQ(rebound.type(), original.type());
    EXPECT_EQ(rebound.ToString(), original.ToString());
  }
}

TEST_F(ValueRoundTripTest, TypedVariantPayloads) {
  constexpr std::string_view kPayloads[] = {
    "NULL",
    "true",
    "false",
    "'hello'",
    "'it''s a duck'",
    "''",
    "'🦆'",
    "chr(0)",
    "'a' || chr(0) || 'b'",
    "chr(0) || chr(0)",
    "-7::TINYINT",
    "-7::SMALLINT",
    "-7::INTEGER",
    "-7::BIGINT",
    "-7::HUGEINT",
    "7::UTINYINT",
    "7::USMALLINT",
    "7::UINTEGER",
    "7::UBIGINT",
    "7::UHUGEINT",
    "1.25::FLOAT",
    "1.25::DOUBLE",
    "'NaN'::DOUBLE",
    "'Infinity'::DOUBLE",
    "'-Infinity'::FLOAT",
    "12.34::DECIMAL(9,2)",
    "12.34::DECIMAL(38,2)",
    "1234567890123456789012345678901234567890::BIGNUM",
    "DATE '2025-01-02'",
    "TIME '12:34:56'",
    "'12:34:56.123456789'::TIME_NS",
    "'12:34:56+01'::TIMETZ",
    "TIMESTAMP '2025-01-02 12:34:56'",
    "'2025-01-02 12:34:56'::TIMESTAMP_S",
    "'2025-01-02 12:34:56.123'::TIMESTAMP_MS",
    "'2025-01-02 12:34:56.123456789'::TIMESTAMP_NS",
    "'2025-01-02 12:34:56+01'::TIMESTAMPTZ",
    "'2025-01-02 12:34:56.123456789+01'::TIMESTAMPTZ_NS",
    "INTERVAL '1 day 2 seconds'",
    "'00000000-0000-0000-0000-000000000001'::UUID",
    // PostgreSQL bytea input cannot mix text and DuckDB's byte escapes.
    "X'610062'",
    "'a''b'::BLOB",
    "'10101'::BIT",
    "'POINT (1 2)'::GEOMETRY",
    "[]::SMALLINT[]",
    "[1::SMALLINT,2::SMALLINT,NULL]",
    "[1::SMALLINT::VARIANT,'x'::VARIANT,NULL::VARIANT]",
    "[NULL,NULL]",
    "{}",
    "{'empty': {}, 'n': NULL}",
    "{'it''s': 7::SMALLINT, 'nested': ['x',NULL]}",
    "{'slash\\key': {'🦆': 12.34::DECIMAL(9,2)}}",
    "{'items': [1::SMALLINT::VARIANT, {'key': 'value'}::VARIANT]}",
  };
  for (auto payload : kPayloads) {
    SCOPED_TRACE(payload);
    EXPECT_NO_THROW(CheckVariant(absl::StrCat("(", payload, ")::VARIANT")));
  }
}

TEST_F(ValueRoundTripTest, NestedVariantTypes) {
  for (std::string_view expression :
       {"[1::SMALLINT::VARIANT,'x'::VARIANT]::VARIANT",
        "{'v': 7::SMALLINT}::VARIANT"}) {
    SCOPED_TRACE(expression);
    const auto sql = Eval(expression).ToSQLString();
    EXPECT_EQ(VariantProperty("variant_typeof", sql,
                              expression.front() == '[' ? "[1]" : ".v"),
              Value{"INT16"});
  }

  constexpr uint32_t kDepth = 12;
  const auto deep = absl::StrCat(
    duckdb::StringUtil::Repeat("{'nested': [", kDepth),
    "{'it''s': [7::SMALLINT::VARIANT, 12.34::DECIMAL(9,2)::VARIANT, "
    "'a''b'::VARIANT]}::VARIANT",
    duckdb::StringUtil::Repeat(", NULL::VARIANT]}::VARIANT", kDepth));
  const auto path = duckdb::StringUtil::Repeat(".nested[1]", kDepth);
  const auto rendered = CheckVariant(deep);
  for (auto index : {"[1]", "[2]", "[3]"}) {
    const auto child = absl::StrCat(path, "['it''s']", index);
    SCOPED_TRACE(child);
    EXPECT_EQ(VariantProperty("variant_typeof", deep, child),
              VariantProperty("variant_typeof", rendered, child));
  }
}

TEST_F(ValueRoundTripTest, VariantObjectKeysFromJson) {
  // JSON ships with SereneDB, so every build must preserve object keys.
  for (auto json :
       {R"({})", R"({"a":1})", R"({"outer":{"x":2}})", R"({"\u0000":1})"}) {
    SCOPED_TRACE(json);
    const auto expression = absl::StrCat("'", json, "'::JSON::VARIANT");
    const auto rendered = CheckVariant(expression);
    EXPECT_EQ(VariantProperty("variant_keys", expression),
              VariantProperty("variant_keys", rendered));
  }
}

TEST_F(ValueRoundTripTest, SignedZero) {
  // SereneDB disables IEEE division by default. The reciprocal must
  // distinguish positive and negative infinity to detect a lost sign.
  const auto result = _connection.Query("SET ieee_floating_point_ops = true");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  const auto reciprocal = [this](std::string_view sql) {
    return Eval(absl::StrCat("1.0 / (", sql, ")::DOUBLE"));
  };
  for (auto type : {"FLOAT", "DOUBLE"}) {
    for (auto suffix : {"", "::VARIANT"}) {
      const auto expression = absl::StrCat("'-0.0'::", type, suffix);
      SCOPED_TRACE(expression);
      const auto original = Eval(expression);
      const auto rendered = original.ToSQLString();
      EXPECT_EQ(Eval(rendered).type(), original.type());
      const auto expected = reciprocal(expression);
      EXPECT_EQ(expected,
                Value::DOUBLE(-std::numeric_limits<double>::infinity()));
      EXPECT_EQ(reciprocal(rendered), expected);
    }
  }
}

}  // namespace
