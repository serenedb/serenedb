////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/optimizer/regex_range_filter.hpp"

#include "iresearch/function/scalar/regexp.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> RegexRangeFilter::Rewrite(
  std::unique_ptr<LogicalOperator> op) {
  for (idx_t child_idx = 0; child_idx < op->children.size(); child_idx++) {
    op->children[child_idx] = Rewrite(std::move(op->children[child_idx]));
  }

  if (op->type != LogicalOperatorType::LOGICAL_FILTER) {
    return op;
  }

  auto new_filter = std::make_unique<LogicalFilter>();

  for (auto& expr : op->expressions) {
    if (expr->GetExpressionType() == ExpressionType::BOUND_FUNCTION) {
      auto& func = downCast<BoundFunctionExpression>(*expr);
      if (func.Function().GetName() != "regexp_full_match" ||
          func.GetChildren().size() != 2) {
        continue;
      }
      auto& info = downCast<RegexpMatchesBindData>(*func.BindInfo());
      if (!info.range_success || func.GetChildren()[0]->GetExpressionClass() !=
                                   ExpressionClass::BOUND_COLUMN_REF) {
        continue;
      }
      auto filter_left = BoundComparisonExpression::Create(
        ExpressionType::COMPARE_GREATERTHANOREQUALTO,
        func.GetChildren()[0]->Copy(),
        std::make_unique<BoundConstantExpression>(
          Value::BLOB_RAW(info.range_min)));
      auto filter_right = BoundComparisonExpression::Create(
        ExpressionType::COMPARE_LESSTHANOREQUALTO,
        func.GetChildren()[0]->Copy(),
        std::make_unique<BoundConstantExpression>(
          Value::BLOB_RAW(info.range_max)));
      auto filter_expr = std::make_unique<BoundConjunctionExpression>(
        ExpressionType::CONJUNCTION_AND, std::move(filter_left),
        std::move(filter_right));

      new_filter->expressions.push_back(std::move(filter_expr));
    }
  }

  if (!new_filter->expressions.empty()) {
    new_filter->children = std::move(op->children);
    op->children.clear();
    op->children.push_back(std::move(new_filter));
  }

  return op;
}

}  // namespace duckdb
