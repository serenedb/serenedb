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

#include <absl/base/config.h>
#include <absl/strings/match.h>
#include <absl/strings/str_format.h>
#include <gtest/gtest.h>

#include <functional>
#include <string>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"

namespace duckdb {

using irs::utils::downCast;

namespace {

#if defined(ABSL_HAVE_ADDRESS_SANITIZER) || \
  defined(ABSL_HAVE_MEMORY_SANITIZER) || defined(ABSL_HAVE_THREAD_SANITIZER)
static constexpr auto kDeadlineStop = std::chrono::seconds(30);
#else
static constexpr auto kDeadlineStop = std::chrono::seconds(2);
#endif

static const Expression& ProjectedExpression(const LogicalOperator& plan) {
  std::reference_wrapper<const LogicalOperator> op = plan;
  while (op.get().type != LogicalOperatorType::LOGICAL_PROJECTION) {
    EXPECT_TRUE(op.get().children.size() == 1);
    op = *op.get().children.at(0);
  }
  auto& projection = downCast<LogicalProjection>(op.get());
  EXPECT_TRUE(projection.expressions.size() == 1);
  return *projection.expressions.at(0);
}

static bool HasConstantChild(const Expression& expr, const Value& value) {
  for (auto& child : downCast<BoundFunctionExpression>(expr).GetChildren()) {
    if (child->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
        downCast<BoundConstantExpression>(*child).GetValue() == value) {
      return true;
    }
  }
  return false;
}

TEST(LargeConstantValuesTest,
     ConstantExpressionsWithLargeResultsAreNotFoldedIntoValues) {
  Connection con;
  con.Query("CREATE TEMP TABLE t AS SELECT i AS x FROM range(10) r(i)")
    ->ThrowIfError();
  sdb::test::BeginStatement(*con.context);

  auto plan = con.context->ExtractPlan("SELECT list_reverse(range(3)) FROM t");
  ASSERT_TRUE(ProjectedExpression(*plan).GetExpressionClass() ==
              ExpressionClass::BOUND_CONSTANT);

  plan = con.context->ExtractPlan("SELECT range(1024)::BIGINT[1024] FROM t");
  ASSERT_TRUE(ProjectedExpression(*plan).GetExpressionClass() ==
              ExpressionClass::BOUND_CONSTANT);

  plan = con.context->ExtractPlan("SELECT list_reverse(range(1000000)) FROM t");
  auto& large = ProjectedExpression(*plan);
  ASSERT_TRUE(large.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION);
  ASSERT_TRUE(downCast<BoundFunctionExpression>(large)
                .GetChildren()[0]
                ->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION);

  plan = con.context->ExtractPlan(
    "SELECT x + len(list_reverse(range(1000000))) FROM t");
  auto& sum = ProjectedExpression(*plan);
  ASSERT_TRUE(sum.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION);
  ASSERT_TRUE(HasConstantChild(sum, Value::BIGINT(1000000)));
  con.Rollback();

  auto result =
    con.Query("SELECT sum(list_reverse(range(1000000))[x + 1]) FROM t");
  test::CheckColumn(*result, 0, {Value::HUGEINT(9999945)});
  result = con.Query(
    "SELECT len(list_resize([1], 10000000)), length(repeat('ab', 5000000))");
  test::CheckColumn(*result, 0, {Value::BIGINT(10000000)});
  test::CheckColumn(*result, 1, {Value::BIGINT(10000000)});
}

static const Expression& LenArgument(const Expression& sum, idx_t i) {
  auto& len = downCast<BoundFunctionExpression>(
    *downCast<BoundFunctionExpression>(sum).GetChildren()[i]);
  return *len.GetChildren()[0];
}

static idx_t RangeCalls(const Expression& expr) {
  idx_t count =
    expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
    downCast<BoundFunctionExpression>(expr).Function().GetName() == "range";
  ExpressionIterator::EnumerateChildren(
    expr, [&](const Expression& child) { count += RangeCalls(child); });
  return count;
}

TEST(LargeConstantValuesTest,
     ARepeatedConstantMacroArgumentBecomesALiteralOnlyWhenItIsSmall) {
  Connection con;
  con.Query("CREATE MACRO twice_len(l) AS len(l) + len(l)")->ThrowIfError();
  con
    .Query(
      "CREATE MACRO either_len(c, l) AS CASE WHEN c THEN len(l) ELSE -len(l) "
      "END")
    ->ThrowIfError();
  con.Query("PRAGMA disable_optimizer")->ThrowIfError();
  sdb::test::BeginStatement(*con.context);

  auto plan = con.context->ExtractPlan("SELECT twice_len(range(3))");
  auto& small = ProjectedExpression(*plan);
  ASSERT_TRUE(LenArgument(small, 0).GetExpressionClass() ==
              ExpressionClass::BOUND_CONSTANT);
  ASSERT_TRUE(LenArgument(small, 1).GetExpressionClass() ==
              ExpressionClass::BOUND_CONSTANT);

  for (auto count : {10000, 1000000}) {
    plan = con.context->ExtractPlan(
      absl::StrFormat("SELECT twice_len(range(%d))", count));
    ASSERT_TRUE(RangeCalls(ProjectedExpression(*plan)) == 1);
    plan = con.context->ExtractPlan(
      absl::StrFormat("SELECT either_len(true, range(%d))", count));
    ASSERT_TRUE(RangeCalls(ProjectedExpression(*plan)) > 0);
  }
  con.Rollback();
  con.Query("PRAGMA enable_optimizer")->ThrowIfError();

  auto result = con.Query(
    "SELECT twice_len(range(1000000)), either_len(false, range(10000))");
  test::CheckColumn(*result, 0, {Value::BIGINT(2000000)});
  test::CheckColumn(*result, 1, {Value::BIGINT(-10000)});
}

TEST(LargeConstantValuesTest,
     KernelsThatBuildOneHugeValueStopAtTheQueryDeadline) {
  Connection con;
  con
    .Query(
      "CREATE TEMP TABLE big AS SELECT repeat('a', 100000000) AS a, "
      "repeat('ab', "
      "30000000) AS ab, "
      "repeat('a,', 60000000) AS csv")
    ->ThrowIfError();

  struct DeadlineQuery {
    idx_t timeout_ms;
    const char* sql;
  };
  const DeadlineQuery queries[] = {
    {100, "SELECT len(list_resize([true], n)) FROM (VALUES (2000000000)) t(n)"},
    {100, "SELECT len(list_resize([true], 2000000000))"},
    {10, "SELECT length(lpad('x', 1000000000, 'y'))"},
    {10, "SELECT length(rpad('x', 1000000000, 'y'))"},
    {100, "SELECT length(replace(a, 'a', 'bb')) FROM big"},
    {100, "SELECT length(regexp_replace(a, 'a', 'b', 'g')) FROM big"},
    {100, "SELECT len(regexp_extract_all(ab, 'a')) FROM big"},
    {100, "SELECT len(string_split(csv, ',')) FROM big"}};
  for (auto& query : queries) {
    con.Query(absl::StrFormat("SET max_execution_time = %d", query.timeout_ms))
      ->ThrowIfError();
    auto start = std::chrono::steady_clock::now();
    auto result = con.Query(query.sql);
    auto elapsed = std::chrono::steady_clock::now() - start;
    ASSERT_TRUE(result->HasError());
    ASSERT_TRUE(
      absl::StrContains(result->GetError(), "maximum execution time"));
    ASSERT_TRUE(elapsed < kDeadlineStop);
  }
}

}  // namespace
}  // namespace duckdb
