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

#include <absl/strings/str_format.h>
#include <gtest/gtest.h>

#include <functional>
#include <string>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/session/connection.hpp"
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
}

}  // namespace
}  // namespace duckdb
