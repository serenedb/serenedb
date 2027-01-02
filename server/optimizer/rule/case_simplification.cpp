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

#include "server/optimizer/rule/case_simplification.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/expression/case.hpp"

namespace duckdb {

std::unique_ptr<Expression> CaseSimplificationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& root = downCast<BoundCaseExpression>(bindings[0].get());
  auto& checks = root.CaseChecksMutable();
  auto kept = checks.begin();
  for (auto it = checks.begin(); it != checks.end(); ++it) {
    if (it->when_expr->IsFoldable()) {
      Value constant_value;
      if (ExpressionExecutor::TryEvaluateFoldable(
            rewriter.context, *it->when_expr, constant_value)) {
        const auto condition =
          constant_value.DefaultCastAs(LogicalType::BOOLEAN);
        if (!condition.IsNull() && BooleanValue::Get(condition)) {
          root.ElseMutable() = std::move(it->then_expr);
          break;
        }
        continue;
      }
    }
    if (kept != it) {
      *kept = std::move(*it);
    }
    ++kept;
  }
  checks.erase(kept, checks.end());
  if (checks.empty()) {
    return Expression::PreserveReturnType(root.GetReturnType(),
                                          std::move(root.ElseMutable()));
  }
  return nullptr;
}

}  // namespace duckdb
