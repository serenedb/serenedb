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

#include "iresearch/optimizer/scalar_fn_pushdown.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/common/types.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

bool PassesEveryRow(const LogicalOperator& op, const LogicalGet& get) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET:
      return &op == &get;
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_WINDOW:
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      return PassesEveryRow(*op.children[0], get);
    case LogicalOperatorType::LOGICAL_LOOKUP_JOIN:
      return PassesEveryRow(*op.children[0], get) ||
             PassesEveryRow(*op.children[1], get);
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      const auto type = downCast<LogicalComparisonJoin>(op).join_type;
      const bool left = IsLeftOuterJoin(type) || type == JoinType::MARK ||
                        type == JoinType::SINGLE;
      return (left && PassesEveryRow(*op.children[0], get)) ||
             (IsRightOuterJoin(type) && PassesEveryRow(*op.children[1], get));
    }
    default:
      return false;
  }
}

bool ReadsByPosition(const LogicalOperator& op, idx_t child) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
    case LogicalOperatorType::LOGICAL_WINDOW:
    case LogicalOperatorType::LOGICAL_UNNEST:
    case LogicalOperatorType::LOGICAL_LIMIT:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_TOP_N:
    case LogicalOperatorType::LOGICAL_SAMPLE:
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
    case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_LOOKUP_JOIN:
      return false;
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      return child == 0;
    default:
      return true;
  }
}

bool ReadsSomeRows(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_FILTER:
      return op.expressions.size() > 1;
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      return !absl::c_all_of(downCast<LogicalComparisonJoin>(op).conditions,
                             [](const JoinCondition& condition) {
                               return condition.IsComparison();
                             });
    default:
      return false;
  }
}

}  // namespace

void ScalarFnCollect::VisitOperator(LogicalOperator& op) {
  VisitOperatorChildren(op);
  for (idx_t child = 0; child < op.children.size(); child++) {
    if (ReadsByPosition(op, child)) {
      KeepColumns(*op.children[child], analyses, projections);
    }
  }
  reader = op;
  some_rows = ReadsSomeRows(op);
  if (op.type != LogicalOperatorType::LOGICAL_PROJECTION ||
      !projections.count(downCast<LogicalProjection>(op).table_index)) {
    VisitOperatorExpressions(op);
    return;
  }
  for (auto& expr : op.expressions) {
    if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      VisitExpression(&expr);
    }
  }
}

std::unique_ptr<Expression> ScalarFnCollect::VisitBranches(
  std::unique_ptr<Expression>* ptr) {
  const bool outer = some_rows;
  ExpressionIterator::EnumerateChildren(
    **ptr, [&](std::unique_ptr<Expression>& child) {
      VisitExpression(&child);
      some_rows = true;
    });
  some_rows = outer;
  return std::move(*ptr);
}

std::unique_ptr<Expression> ScalarFnCollect::VisitReplace(
  BoundAggregateExpression& expr, std::unique_ptr<Expression>* ptr) {
  const auto& children = expr.GetChildren();
  if (expr.Function().GetName() != "count" || expr.IsDistinct() ||
      expr.GetOrderBys() || children.size() != 1 ||
      children[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return nullptr;
  }
  const auto binding =
    Resolve(downCast<BoundColumnRefExpression>(*children[0]).Binding(),
            analyses, projections);
  if (!binding) {
    return nullptr;
  }
  auto& analysis = binding->analysis;
  analysis.col_to_expr.try_emplace(binding->column_index, any_value.get());
  analysis.worth_pushing.insert(binding->column_index);
  if (auto& filter = expr.GetFilterMutable()) {
    VisitExpression(&filter);
  }
  return std::move(*ptr);
}

std::unique_ptr<Expression> ScalarFnCollect::VisitReplace(
  BoundCaseExpression&, std::unique_ptr<Expression>* ptr) {
  return VisitBranches(ptr);
}

std::unique_ptr<Expression> ScalarFnCollect::VisitReplace(
  BoundConjunctionExpression&, std::unique_ptr<Expression>* ptr) {
  return VisitBranches(ptr);
}

std::unique_ptr<Expression> ScalarFnCollect::VisitReplace(
  BoundColumnRefExpression& expr, std::unique_ptr<Expression>* ptr) {
  if (const auto binding = Resolve(expr.Binding(), analyses, projections)) {
    // Column is used without function applied to it, register a conflict.
    // Not emplace() as we need to update the value if it was present
    binding->analysis.col_to_expr[binding->column_index] = nullptr;
  }
  return std::move(*ptr);
}

std::unique_ptr<Expression> ScalarFnCollect::VisitReplace(
  BoundFunctionExpression& expr, std::unique_ptr<Expression>* ptr) {
  if (BoundCastExpression::IsCast(expr)) {
    // Casts are handled by the dedicated cast pushdown
    // (CastCollect/CastReplace). Descend into the cast so its child column is
    // registered as a conflict for scalar-function pushdown, matching the
    // pre-function behavior.
    return nullptr;
  }
  const auto function = ExpressionFilter::GetColumnFunction(expr);
  if (!function || function->input->GetExpressionType() !=
                     ExpressionType::BOUND_COLUMN_REF) {
    // Descend into children so e.g. fn(col, other) still sees "col" and
    // registers a conflict
    return nullptr;
  }
  const auto& bound_col = downCast<BoundColumnRefExpression>(*function->input);
  const auto binding = Resolve(bound_col.Binding(), analyses, projections);
  if (!binding) {
    return nullptr;
  }
  auto& [get, col_to_expr, worth_pushing, _] = binding->analysis;
  if (function->kind == ExpressionFilter::ColumnFunction::Kind::BYTE_LENGTH ||
      (!some_rows && absl::c_any_of(reader->children, [&](const auto& child) {
        return PassesEveryRow(*child, get);
      }))) {
    worth_pushing.insert(binding->column_index);
  }

  const auto [it, first] =
    col_to_expr.try_emplace(binding->column_index, &expr);
  if (!first && it->second) {
    const auto pushed = ExpressionFilter::GetColumnFunction(*it->second);
    if (!pushed) {
      it->second = &expr;
    } else if (!pushed->Computes(*function)) {
      it->second = nullptr;
    }
  }

  return std::move(*ptr);
}

std::unique_ptr<Expression> ScalarFnCollect::VisitReplace(
  BoundOperatorExpression& expr, std::unique_ptr<Expression>* ptr) {
  if (expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
    return VisitBranches(ptr);
  }
  if ((expr.GetExpressionType() != ExpressionType::OPERATOR_IS_NULL &&
       expr.GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL) ||
      expr.GetChildren().size() != 1 ||
      expr.GetChildren()[0]->GetExpressionType() !=
        ExpressionType::BOUND_COLUMN_REF) {
    return nullptr;
  }
  return std::move(*ptr);
}

void ScalarFnReplace::VisitOperator(LogicalOperator& op) {
  VisitOperatorExpressions(op);
  VisitOperatorChildren(op);
}

std::unique_ptr<Expression> ScalarFnReplace::VisitReplace(
  BoundColumnRefExpression& expr, std::unique_ptr<Expression>* ptr) {
  const auto binding = Resolve(expr.Binding(), analyses, projections);
  if (!binding) {
    return std::move(*ptr);
  }

  const auto& [analysis, column_index, projection, projection_column_index] =
    *binding;
  if (CanPushdownColumn(analysis, column_index)) {
    const LogicalType return_type =
      analysis.get.returned_types[analysis.StorageIndex(column_index)];
    expr.SetReturnType(return_type);
    if (projection != nullptr && !projection->types.empty()) {
      projection->types[projection_column_index] = return_type;
    }
  }

  return std::move(*ptr);
}

std::unique_ptr<Expression> ScalarFnReplace::VisitReplace(
  BoundFunctionExpression& expr, std::unique_ptr<Expression>* ptr) {
  if (BoundCastExpression::IsCast(expr)) {
    // Casts are handled by the dedicated cast pushdown
    // (CastCollect/CastReplace).
    return nullptr;
  }
  if (!ExpressionFilter::GetColumnFunction(expr) ||
      expr.GetChildren()[0]->GetExpressionType() !=
        ExpressionType::BOUND_COLUMN_REF) {
    return nullptr;  // Same as in ScalarFnCollect::VisitReplace
  }
  std::unique_ptr<Expression>& bound_col_base = expr.GetChildrenMutable()[0];
  const auto& bound_col = downCast<BoundColumnRefExpression>(*bound_col_base);
  const auto binding = Resolve(bound_col.Binding(), analyses, projections);
  if (!binding) {
    return nullptr;
  }

  const auto& [analysis, column_index, projection, projection_column_index] =
    *binding;
  if (!CanPushdownColumn(analysis, column_index)) {
    return std::move(*ptr);
  }

  const LogicalType return_type =
    analysis.get.returned_types[analysis.StorageIndex(column_index)];
  bound_col_base->SetAlias(expr.GetName());
  bound_col_base->SetReturnType(return_type);
  if (projection != nullptr && !projection->types.empty()) {
    projection->types[projection_column_index] = return_type;
  }
  return std::move(bound_col_base);
}

ScalarFnCollect::ScalarFnCollect(Analyses& analyses,
                                 const Projections& projections)
  : analyses(analyses),
    projections(projections),
    any_value(std::make_unique<BoundConstantExpression>(Value::BIGINT(1))) {}

ScalarFnReplace::ScalarFnReplace(Analyses& analyses,
                                 const Projections& projections)
  : analyses(analyses), projections(projections) {}

}  // namespace duckdb
