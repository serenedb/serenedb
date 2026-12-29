////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"

namespace duckdb {

using irs::utils::downCast;

namespace {

static idx_t CheckSharedLambdaBodies(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return 0;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  idx_t lambdas = 0;
  for (auto& child : function.GetChildren()) {
    if (child->GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) {
      lambdas += CheckSharedLambdaBodies(*child);
      continue;
    }
    auto body = downCast<BoundLambdaExpression>(*child).LambdaExpr();
    EXPECT_TRUE(body.get() == downCast<LambdaFunctionData>(*function.BindInfo())
                                .GetLambdaExpression()
                                .get());
    auto copy = child->Copy();
    EXPECT_TRUE(body.get() ==
                downCast<BoundLambdaExpression>(*copy).LambdaExpr().get());
    lambdas += 1 + CheckSharedLambdaBodies(*body);
  }
  return lambdas;
}

TEST(WideQueryShapesTest,
     FiltersDerivedFromAWideDisjunctionKeepThePlanShallow) {
  Connection con;
  con
    .Query(
      "CREATE TEMP TABLE t AS SELECT i AS a, i % 7 AS b, DATE '2000-01-01' + "
      "i::INTEGER AS d FROM range(100000) r(i)")
    ->ThrowIfError();

  std::vector<std::string> terms;
  for (idx_t i = 0; i < 5000; i++) {
    terms.push_back(absl::StrFormat("(a = %d AND b = %d)", i, i % 7));
  }
  auto result =
    con.Query("SELECT count(*) FROM t WHERE " + absl::StrJoin(terms, " OR "));
  test::CheckColumn(*result, 0, {5000});

  std::vector<std::string> years;
  for (idx_t year = 1; year <= 20000; year++) {
    years.push_back(absl::StrCat(year));
  }
  result = con.Query("SELECT count(*) FROM t WHERE year(d) IN (" +
                     absl::StrJoin(years, ", ") + ")");
  test::CheckColumn(*result, 0, {100000});
}

TEST(WideQueryShapesTest, OrderDependenciesOfAWideUNIONALLStayLinear) {
  Connection con;

  con.Query("SET SESSION preserve_insertion_order=true")->ThrowIfError();
  std::vector<std::string> branches;
  for (idx_t i = 0; i < 20000; i++) {
    branches.push_back(absl::StrFormat("SELECT %d AS v", i));
  }
  auto result = con.Query(absl::StrJoin(branches, " UNION ALL "));
  result->ThrowIfError();
  ASSERT_TRUE(result->RowCount() == 20000);
  idx_t row = 0;
  for (auto& chunk : result->Collection().Chunks()) {
    for (idx_t i = 0; i < chunk.size(); i++) {
      ASSERT_TRUE(chunk.GetValue(0, i) ==
                  Value::INTEGER(NumericCast<int32_t>(row++)));
    }
  }
  ASSERT_TRUE(row == 20000);
}

TEST(WideQueryShapesTest,
     DecorrelatingALongChainOfEXISTSSubqueriesStopsAtTheQueryDeadline) {
  Connection con;
  con.Query("SET max_execution_time = 1000")->ThrowIfError();

  std::vector<std::string> terms;
  for (idx_t k = 0; k < 400; k++) {
    terms.push_back(absl::StrFormat(
      "EXISTS (SELECT 1 FROM range(10) s%d(b) WHERE s%d.b = (t.a + %d) %% 10)",
      k, k, k));
  }
  auto start = std::chrono::steady_clock::now();
  auto result = con.Query("SELECT count(*) FROM range(10) t(a) WHERE " +
                          absl::StrJoin(terms, " AND "));
  auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(result->HasError());
  ASSERT_TRUE(absl::StrContains(result->GetError(), "maximum execution time"));
  ASSERT_TRUE(elapsed < std::chrono::seconds(20));
}

TEST(WideQueryShapesTest, NestedLambdasShareOneBodyWithTheirBindDataAndCopies) {
  Connection con;

  std::string expr = "x";
  for (idx_t k = 0; k < 200; k++) {
    expr = absl::StrFormat("list_transform([%d], lambda v%d: %s + v%d)[1]", k,
                           k, expr, k);
  }
  sdb::test::BeginStatement(*con.context);
  auto plan =
    con.context->ExtractPlan("SELECT " + expr + " FROM range(3) t(x)");
  std::reference_wrapper<LogicalOperator> op = *plan;
  while (op.get().type != LogicalOperatorType::LOGICAL_PROJECTION) {
    op = *op.get().children[0];
  }
  ASSERT_TRUE(CheckSharedLambdaBodies(
                *downCast<LogicalProjection>(op.get()).expressions[0]) == 200);
  con.Rollback();

  auto result = con.Query("SELECT " + expr + " FROM range(3) t(x) ORDER BY 1");
  test::CheckColumn(*result, 0, {19900, 19901, 19902});
}

TEST(WideQueryShapesTest, OrderingALongJoinChainGreedilyEvaluatesEachPairOnce) {
  Connection con;

  std::vector<std::string> tables;
  std::vector<std::string> predicates;
  for (idx_t k = 0; k < 64; k++) {
    tables.push_back(absl::StrFormat("range(10) r%d(c)", k));
    if (k > 0) {
      predicates.push_back(absl::StrFormat("r%d.c = r%d.c", k - 1, k));
    }
  }
  auto result =
    con.Query("SELECT count(*) FROM " + absl::StrJoin(tables, ", ") +
              " WHERE " + absl::StrJoin(predicates, " AND "));
  test::CheckColumn(*result, 0, {10});
}

TEST(WideQueryShapesTest,
     AlternatingANDAndORLevelsPlanWithoutReHashingTheirSubtrees) {
  Connection con;
  con
    .Query(
      "CREATE TEMP TABLE t AS SELECT i AS a, i % 7 AS b FROM range(1000) r(i)")
    ->ThrowIfError();

  std::string predicate = "a > 0";
  for (idx_t level = 200; level > 0; level--) {
    auto op = level % 2 ? "AND" : "OR";
    predicate = absl::StrFormat("(a > %d %s (%s) %s b < %d)", level, op,
                                predicate, op, level % 7);
  }
  auto query = "SELECT count(*) FROM t WHERE " + predicate;
  auto optimized = con.Query(query);
  optimized->ThrowIfError();
  con.Query("SET disabled_optimizers = 'expression_rewriter'")->ThrowIfError();
  auto unoptimized = con.Query(query);
  unoptimized->ThrowIfError();
  ASSERT_TRUE(optimized->Collection().GetValue(0, 0) ==
              unoptimized->Collection().GetValue(0, 0));
}

}  // namespace
}  // namespace duckdb
