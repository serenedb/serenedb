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
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <limits>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/database_connector/query/query_writer.hpp"
#include "iresearch/database_connector/table_scan/filter_pushdown.hpp"

namespace sdb::connector {
namespace {

using dbconnector::table_scan::FilterPushdown;
using enum duckdb::ExpressionType;

FilterPushdown::Config PostgresConfig() {
  return FilterPushdown::CreateConfig(
    '"', '\'', dbconnector::query::QuoteEscapeStyle::DOUBLE_QUOTE,
    dbconnector::query::Dialect::Postgres, "'\\x", "'::BYTEA", "C");
}

std::string Rendered(duckdb::unique_ptr<duckdb::Expression> expr) {
  const duckdb::ExpressionFilter filter{std::move(expr)};
  return FilterPushdown::TransformFilter(PostgresConfig(), "name", filter, 0);
}

std::string Compared(duckdb::ExpressionType type, duckdb::Value constant) {
  const auto column_type = constant.type();
  return Rendered(duckdb::BoundComparisonExpression::Create(
    type, duckdb::make_uniq<duckdb::BoundReferenceExpression>(column_type, 0),
    duckdb::make_uniq<duckdb::BoundConstantExpression>(std::move(constant))));
}

std::string In(std::vector<duckdb::Value> constants) {
  const auto column_type = constants.front().type();
  return Rendered(duckdb::ExpressionFilter::CreateInExpression(
    duckdb::make_uniq<duckdb::BoundReferenceExpression>(column_type, 0),
    duckdb::vector<duckdb::Value>{constants.begin(), constants.end()}));
}

TEST(PgFilterPushdownTest,
     TextEqualityAndInListsAlsoGiveTheIndexAnUncollatedForm) {
  EXPECT_EQ(Compared(COMPARE_EQUAL, duckdb::Value{"abc"}),
            R"(("name" = 'abc' AND "name" = 'abc' COLLATE "C"))");
  EXPECT_EQ(
    In({duckdb::Value{"abc"}, duckdb::Value{"zzz"}}),
    R"(("name" IN ('abc', 'zzz') AND "name" IN ('abc' COLLATE "C", 'zzz' COLLATE "C")))");
}

TEST(PgFilterPushdownTest,
     TextRangesAndInequalitiesCompareOnlyUnderTheByteCollation) {
  EXPECT_EQ(Compared(COMPARE_LESSTHAN, duckdb::Value{"abc"}),
            R"("name" < 'abc' COLLATE "C")");
  EXPECT_EQ(Compared(COMPARE_GREATERTHANOREQUALTO, duckdb::Value{"abc"}),
            R"("name" >= 'abc' COLLATE "C")");
  EXPECT_EQ(Compared(COMPARE_NOTEQUAL, duckdb::Value{"abc"}),
            R"("name" != 'abc' COLLATE "C")");
}

TEST(PgFilterPushdownTest, NumbersAreComparedWithoutACollation) {
  EXPECT_EQ(Compared(COMPARE_EQUAL, duckdb::Value::INTEGER(7)),
            R"("name" = 7)");
  EXPECT_EQ(In({duckdb::Value::INTEGER(1), duckdb::Value::INTEGER(5)}),
            R"("name" IN (1, 5))");
}

TEST(PgFilterPushdownTest, DoublesKeepTheSignOfInfinityAndZero) {
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  EXPECT_EQ(Compared(COMPARE_EQUAL, duckdb::Value::DOUBLE(-kInfinity)),
            R"("name" = '-inf'::DOUBLE PRECISION)");
  EXPECT_EQ(Compared(COMPARE_GREATERTHAN, duckdb::Value::DOUBLE(-kInfinity)),
            R"("name" > '-inf'::DOUBLE PRECISION)");
  EXPECT_EQ(Compared(COMPARE_LESSTHAN, duckdb::Value::DOUBLE(kInfinity)),
            R"("name" < 'inf'::DOUBLE PRECISION)");
  EXPECT_EQ(Compared(COMPARE_EQUAL, duckdb::Value::DOUBLE(-0.0)),
            R"("name" = '-0'::DOUBLE PRECISION)");
  EXPECT_EQ(
    Compared(COMPARE_EQUAL,
             duckdb::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN())),
    R"("name" = 'nan'::DOUBLE PRECISION)");
  EXPECT_EQ(
    In({duckdb::Value::DOUBLE(-kInfinity), duckdb::Value::DOUBLE(-0.0),
        duckdb::Value::DOUBLE(1.5)}),
    R"("name" IN ('-inf'::DOUBLE PRECISION, '-0'::DOUBLE PRECISION, 1.5))");
}

}  // namespace
}  // namespace sdb::connector
