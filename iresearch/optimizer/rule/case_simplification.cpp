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

#include "iresearch/optimizer/rule/case_simplification.hpp"

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

CaseSimplificationRule::CaseSimplificationRule() {
  // match on a CaseExpression that has a ConstantExpression as a check
  auto op = std::make_unique<CaseExpressionMatcher>();
  root = std::move(op);
}

std::unique_ptr<Expression> CaseSimplificationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) const {
  auto& root = downCast<BoundCaseExpression>(bindings[0].get());
  for (idx_t i = 0; i < root.CaseChecksMutable().size(); i++) {
    auto& case_check = root.CaseChecksMutable()[i];
    if (case_check.when_expr->IsFoldable()) {
      // the WHEN check is a foldable expression
      // use an ExpressionExecutor to execute the expression
      Value constant_value;
      if (!ExpressionExecutor::TryEvaluateFoldable(
            rewriter.context, *case_check.when_expr, constant_value)) {
        continue;
      }

      // fold based on the constant condition
      auto condition = constant_value.DefaultCastAs(LogicalType::BOOLEAN);
      if (condition.IsNull() || !BooleanValue::Get(condition)) {
        // the condition is always false: remove this case check
        root.CaseChecksMutable().erase(root.CaseChecksMutable().begin() + i);
        i--;
      } else {
        // the condition is always true
        // move the THEN clause to the ELSE of the case
        root.ElseMutable() = std::move(case_check.then_expr);
        // remove this case check and any case checks after this one
        root.CaseChecksMutable().erase(
          root.CaseChecksMutable().begin() + NumericCast<int64_t>(i),
          root.CaseChecksMutable().end());
        break;
      }
    }
  }
  if (root.CaseChecksMutable().empty()) {
    // no case checks left: return the ELSE expression
    return Expression::PreserveReturnType(root.GetReturnType(),
                                          std::move(root.ElseMutable()));
  }
  return nullptr;
}

}  // namespace duckdb
