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

#include "iresearch/optimizer/rule/conjunction_simplification.hpp"

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

ConjunctionSimplificationRule::ConjunctionSimplificationRule() {
  // match on a ComparisonExpression that has a ConstantExpression as a check
  auto op = std::make_unique<ConjunctionExpressionMatcher>();
  op->matchers.push_back(std::make_unique<FoldableConstantMatcher>());
  op->policy = SetMatcher::Policy::SOME;
  root = std::move(op);
}

std::unique_ptr<Expression> ConjunctionSimplificationRule::RemoveExpression(
  BoundConjunctionExpression& conj, const Expression& expr) {
  for (idx_t i = 0; i < conj.GetChildrenMutable().size(); i++) {
    if (conj.GetChildrenMutable()[i].get() == &expr) {
      // erase the expression
      conj.GetChildrenMutable().erase(conj.GetChildrenMutable().begin() + i);
      break;
    }
  }
  if (conj.GetChildrenMutable().size() == 1) {
    // one expression remaining: simply return that expression and erase the
    // conjunction
    return std::move(conj.GetChildrenMutable()[0]);
  }
  return nullptr;
}

std::unique_ptr<Expression> ConjunctionSimplificationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) const {
  auto& conjunction = downCast<BoundConjunctionExpression>(bindings[0].get());
  auto& constant_expr = bindings[1].get();
  if (conjunction.GetRewriteGuard() == RewriteGuard::FIXED_CHILDREN) {
    return nullptr;
  }
  // the constant_expr is a scalar expression that we have to fold
  // use an ExpressionExecutor to execute the expression
  D_ASSERT(constant_expr.IsFoldable());
  Value constant_value;
  if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, constant_expr,
                                               constant_value)) {
    return nullptr;
  }
  constant_value = constant_value.DefaultCastAs(LogicalType::BOOLEAN);
  if (constant_value.IsNull()) {
    // FALSE and NULL have the same effect in filters and joins
    if (conjunction.GetExpressionType() != ExpressionType::CONJUNCTION_OR ||
        !is_root ||
        (op.type != LogicalOperatorType::LOGICAL_FILTER &&
         op.type != LogicalOperatorType::LOGICAL_ANY_JOIN)) {
      return nullptr;
    }
    // Continue until every NULL is removed
    changes_made = true;
    return RemoveExpression(conjunction, constant_expr);
  }
  if (conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    if (!BooleanValue::Get(constant_value)) {
      // FALSE in AND, result of expression is false
      return std::make_unique<BoundConstantExpression>(Value::BOOLEAN(false));
    } else {
      // TRUE in AND, remove the expression from the set
      changes_made = true;
      return RemoveExpression(conjunction, constant_expr);
    }
  } else {
    D_ASSERT(conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_OR);
    if (!BooleanValue::Get(constant_value)) {
      // FALSE in OR, remove the expression from the set
      changes_made = true;
      return RemoveExpression(conjunction, constant_expr);
    } else {
      for (auto& child : conjunction.GetChildren()) {
        if (child.get() != &constant_expr && child->IsScored()) {
          return nullptr;
        }
      }
      // TRUE in OR, result of expression is true
      return std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true));
    }
  }
}

}  // namespace duckdb
