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

#include "iresearch/optimizer/constant_or_null_simplification.hpp"

#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression_nullability.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

ConstantOrNullSimplification::ConstantOrNullSimplification(
  ClientContext& context_p)
  : context(context_p) {}

static std::optional<bool> GetBooleanConstant(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return std::optional<bool>();
  }

  auto& constant = downCast<BoundConstantExpression>(expr).GetValue();
  if (constant.IsNull() || constant.type().id() != LogicalTypeId::BOOLEAN) {
    return std::optional<bool>();
  }

  return BooleanValue::Get(constant);
}

static std::optional<bool> GetConstantOrNullBoolean(Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
      expr.GetReturnType().id() != LogicalTypeId::BOOLEAN) {
    return std::optional<bool>();
  }

  auto& func = downCast<BoundFunctionExpression>(expr);
  if (ConstantOrNull::IsConstantOrNull(func, Value::BOOLEAN(true))) {
    return true;
  }

  if (ConstantOrNull::IsConstantOrNull(func, Value::BOOLEAN(false))) {
    return false;
  }

  return std::optional<bool>();
}

//! Whether every input that can still turn the result into NULL is provably NOT
//! NULL.
static bool ConstantOrNullInputsAreNotNull(
  LogicalOperator& input, BoundFunctionExpression& func,
  NotNullExpressionAnalyzer& analyzer) {
  auto& children = func.GetChildren();
  D_ASSERT(children.size() >= 2);

  // Folding is only valid when the NULL-preserving inputs cannot be NULL.
  for (idx_t child_idx = 1; child_idx < children.size(); ++child_idx) {
    if (children[child_idx]->GetExpressionClass() ==
        ExpressionClass::BOUND_CONSTANT) {
      auto& constant =
        downCast<BoundConstantExpression>(*children[child_idx]).GetValue();
      if (!constant.IsNull()) {
        continue;
      }
    }

    if (!analyzer.IsNotNull(input, *children[child_idx])) {
      return false;
    }
  }

  return true;
}

static bool ConstantOrNullInputsAreVolatile(BoundFunctionExpression& func) {
  auto& children = func.GetChildren();
  for (idx_t child_idx = 1; child_idx < children.size(); ++child_idx) {
    if (children[child_idx]->IsVolatile()) {
      return true;
    }
  }
  return false;
}

std::unique_ptr<Expression> ConstantOrNullSimplification::SimplifyExpression(
  LogicalOperator& input, std::unique_ptr<Expression> expr,
  NotNullExpressionAnalyzer& analyzer, bool allow_folding) {
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      child =
        SimplifyExpression(input, std::move(child), analyzer, allow_folding);
    });

  if (expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    if (!allow_folding) {
      return expr;
    }
    auto value = GetConstantOrNullBoolean(*expr);
    if (!value.has_value()) {
      return expr;
    }

    auto& func = downCast<BoundFunctionExpression>(*expr);
    if (!ConstantOrNullInputsAreVolatile(func) &&
        ConstantOrNullInputsAreNotNull(input, func, analyzer)) {
      return std::make_unique<BoundConstantExpression>(
        Value::BOOLEAN(value.value()));
    }

    return expr;
  }

  if (expr->GetExpressionType() != ExpressionType::OPERATOR_NOT) {
    return expr;
  }

  // Push NOT into constant_or_null without dropping per-row NULL checks.
  auto& not_expr = downCast<BoundOperatorExpression>(*expr);
  D_ASSERT(not_expr.GetChildren().size() == 1);

  auto value = GetBooleanConstant(*not_expr.GetChildren()[0]);
  if (value.has_value()) {
    return std::make_unique<BoundConstantExpression>(
      Value::BOOLEAN(!value.value()));
  }

  value = GetConstantOrNullBoolean(*not_expr.GetChildren()[0]);
  if (!value.has_value()) {
    return expr;
  }

  auto& func = downCast<BoundFunctionExpression>(*not_expr.GetChildren()[0]);
  auto& func_children = func.GetChildrenMutable();
  D_ASSERT(func_children.size() >= 2);

  std::vector<std::unique_ptr<Expression>> children;
  children.reserve(func_children.size());
  children.push_back(
    std::make_unique<BoundConstantExpression>(Value::BOOLEAN(!value.value())));
  for (idx_t child_idx = 1; child_idx < func_children.size(); ++child_idx) {
    children.push_back(std::move(func_children[child_idx]));
  }

  return ExpressionRewriter::ConstantOrNull(this->context, std::move(children),
                                            Value::BOOLEAN(!value.value()));
}

std::unique_ptr<LogicalOperator> ConstantOrNullSimplification::OptimizeFilter(
  std::unique_ptr<LogicalOperator> op, bool plan_has_side_effects) {
  auto& filter = downCast<LogicalFilter>(*op);
  if (filter.children.size() != 1) {
    return op;
  }

  // Folding removes the NULL check, so disable it for plans with side effects.
  // Same-statement DML can add NULLs after statistics-based nullability
  // analysis.
  const bool allow_folding = !plan_has_side_effects;

  NotNullExpressionAnalyzer analyzer(context);
  std::vector<std::unique_ptr<Expression>> remaining_expressions;
  remaining_expressions.reserve(filter.expressions.size());
  for (auto& expr : filter.expressions) {
    expr = SimplifyExpression(*filter.children[0], std::move(expr), analyzer,
                              allow_folding);
    auto value = GetBooleanConstant(*expr);
    if (!value.has_value()) {
      remaining_expressions.push_back(std::move(expr));
    } else if (!value.value()) {
      return std::make_unique<LogicalEmptyResult>(std::move(op));
    }
  }

  if (!remaining_expressions.empty()) {
    filter.expressions = std::move(remaining_expressions);
    return op;
  }

  if (filter.projection_map.empty()) {
    return std::move(filter.children[0]);
  }

  remaining_expressions.push_back(
    std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true)));
  filter.expressions = std::move(remaining_expressions);
  return op;
}

std::unique_ptr<LogicalOperator> ConstantOrNullSimplification::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  const bool has_side_effects = op->HasSideEffects();
  return OptimizeInternal(std::move(op), has_side_effects);
}

std::unique_ptr<LogicalOperator> ConstantOrNullSimplification::OptimizeInternal(
  std::unique_ptr<LogicalOperator> op, bool plan_has_side_effects) {
  for (auto& child : op->children) {
    child = OptimizeInternal(std::move(child), plan_has_side_effects);
  }

  if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
    return OptimizeFilter(std::move(op), plan_has_side_effects);
  }

  return op;
}

}  // namespace duckdb
