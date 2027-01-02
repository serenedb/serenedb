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

#include <limits>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/types/value.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/remote/postgres/dialect.hpp"
#include "server/remote/sql/writer.hpp"

namespace sdb::connector {
namespace {

using enum duckdb::ExpressionType;

std::string Rendered(const duckdb::Expression& filter) {
  std::string sql;
  EXPECT_TRUE(
    remote::AppendFilter(remote::kPostgresDialect, sql, R"("name")", filter));
  return sql;
}

std::string Compared(duckdb::ExpressionType type, duckdb::Value constant) {
  const auto column_type = constant.type();
  return Rendered(*duckdb::BoundComparisonExpression::Create(
    type, std::make_unique<duckdb::BoundReferenceExpression>(column_type, 0),
    std::make_unique<duckdb::BoundConstantExpression>(std::move(constant))));
}

std::string In(std::vector<duckdb::Value> constants) {
  const auto column_type = constants.front().type();
  return Rendered(*duckdb::ExpressionFilter::CreateInExpression(
    std::make_unique<duckdb::BoundReferenceExpression>(column_type, 0),
    std::vector<duckdb::Value>{constants.begin(), constants.end()}));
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

TEST(PgFilterPushdownTest, ComparisonsThatAcceptNullsAreWrittenOut) {
  EXPECT_EQ(Compared(COMPARE_DISTINCT_FROM, duckdb::Value::INTEGER(7)),
            R"("name" IS DISTINCT FROM 7)");
  EXPECT_EQ(Compared(COMPARE_NOT_DISTINCT_FROM, duckdb::Value::INTEGER(7)),
            R"("name" IS NOT DISTINCT FROM 7)");
  EXPECT_EQ(Compared(COMPARE_LESSTHANOREQUALTO, duckdb::Value::INTEGER(7)),
            R"("name" <= 7)");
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
