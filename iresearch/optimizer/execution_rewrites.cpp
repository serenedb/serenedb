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

#include "iresearch/optimizer/execution_rewrites.hpp"

#include "iresearch/function/scalar/distance_check.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void ExecutionRewrites::VisitOperator(LogicalOperator& op) {
  LogicalOperatorVisitor::VisitOperator(op);
  if (op.type != LogicalOperatorType::LOGICAL_GET) {
    return;
  }
  auto& filters = downCast<LogicalGet>(op).table_filters;
  for (auto& entry : filters) {
    VisitExpression(&downCast<ExpressionFilter>(entry.Filter()).expr);
  }
  for (const auto& filter : filters.GetMultiColumnFilters()) {
    VisitExpression(&downCast<ExpressionFilter>(*filter).expr);
  }
}

std::unique_ptr<Expression> ExecutionRewrites::VisitReplace(
  BoundFunctionExpression& expr, std::unique_ptr<Expression>*) {
  std::unique_ptr<Expression> rewritten;
  if (BoundComparisonExpression::IsComparison(expr)) {
    rewritten = DistanceCheck::TryCreate(expr);
  } else if (const auto rewrite =
               expr.Function().GetExecutionRewriteCallback()) {
    rewritten = rewrite(expr);
  }
  if (!rewritten) {
    return nullptr;
  }
  if (expr.HasAlias()) {
    rewritten->SetAlias(expr.GetAlias());
  }
  VisitExpressionChildren(*rewritten);
  return rewritten;
}

}  // namespace duckdb
