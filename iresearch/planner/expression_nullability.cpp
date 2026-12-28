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

#include "iresearch/planner/expression_nullability.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool BecomesNull(const Expression& expr,
                        absl::FunctionRef<bool(const Expression&)> is_null) {
  if (is_null(expr)) {
    return true;
  }
  if (expr.GetExpressionType() == ExpressionType::COMPARE_IN ||
      expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN) {
    // a NULL in the list doesn't matter if another item is equal
    bool is_operand = true;
    bool operand_is_null = false;
    bool items_are_null = true;
    ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
      const bool child_is_null = BecomesNull(child, is_null);
      if (is_operand) {
        operand_is_null = child_is_null;
      } else {
        items_are_null = items_are_null && child_is_null;
      }
      is_operand = false;
    });
    return operand_is_null || items_are_null;
  }
  return expr.PropagatesNullValues() &&
         ExpressionIterator::AnyChild(expr, [&](const Expression& child) {
           return BecomesNull(child, is_null);
         });
}

bool ExpressionBecomesNull(
  const Expression& expr,
  const std::function<bool(const BoundColumnRefExpression&)>&
    column_becomes_null) {
  return BecomesNull(expr, [&](const Expression& child) {
    return child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
           column_becomes_null(downCast<BoundColumnRefExpression>(child));
  });
}

bool ExpressionCanThrow(
  ClientContext& context, const Expression& expr,
  const std::function<bool(const BoundColumnRefExpression&)>&
    column_becomes_null) {
  if (!expr.CanThrow()) {
    return false;
  }
  Value constant;
  if (expr.IsConsistent() && expr.IsFoldable() &&
      ExpressionExecutor::TryEvaluateFoldable(context, expr, constant)) {
    return false;
  }
  return !ExpressionBecomesNull(expr, column_becomes_null) ||
         ExpressionIterator::AnyChild(expr, [&](const Expression& child) {
           return ExpressionCanThrow(context, child, column_becomes_null);
         });
}

NotNullExpressionAnalyzer::NotNullExpressionAnalyzer(
  ClientContext& context_p, optional_ptr<LogicalOperator> plan_root_p,
  bool through_expressions)
  : context(context_p),
    plan_root(plan_root_p),
    through_expressions(through_expressions) {}

static bool GetColumnRefBinding(const Expression& expr,
                                ColumnBinding& binding) {
  if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  auto& colref = downCast<BoundColumnRefExpression>(expr);
  if (colref.Depth() != 0) {
    return false;
  }
  binding = colref.Binding();
  return true;
}

static bool IsNullWith(const Expression& expr, const Expression& operand,
                       bool through_expressions) {
  if (!through_expressions) {
    return Expression::Equals(expr, operand);
  }
  return BecomesNull(expr, [&](const Expression& child) {
    return Expression::Equals(child, operand);
  });
}

static bool FilterRejectsNull(const Expression& filter, const Expression& expr,
                              bool through_expressions) {
  if (filter.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    auto& conjunction = downCast<BoundConjunctionExpression>(filter);
    for (auto& child : conjunction.GetChildren()) {
      if (FilterRejectsNull(*child, expr, through_expressions)) {
        return true;
      }
    }
    return false;
  }
  if (filter.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
    auto& conjunction = downCast<BoundConjunctionExpression>(filter);
    if (conjunction.GetChildren().empty()) {
      return false;
    }
    for (auto& child : conjunction.GetChildren()) {
      if (!FilterRejectsNull(*child, expr, through_expressions)) {
        return false;
      }
    }
    return true;
  }
  if (filter.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL) {
    auto& op = downCast<BoundOperatorExpression>(filter);
    return !op.GetChildren().empty() &&
           IsNullWith(*op.GetChildren()[0], expr, through_expressions);
  }
  if (!BoundComparisonExpression::IsComparison(filter) ||
      ComparisonAcceptsNulls(filter.GetExpressionType())) {
    return false;
  }
  auto& comparison = downCast<BoundFunctionExpression>(filter);
  return IsNullWith(BoundComparisonExpression::Left(comparison), expr,
                    through_expressions) ||
         IsNullWith(BoundComparisonExpression::Right(comparison), expr,
                    through_expressions);
}

static bool JoinOutputPreservesChildNonNullability(JoinType join_type,
                                                   idx_t child_idx) {
  switch (join_type) {
    case JoinType::INNER:
      return child_idx < 2;
    case JoinType::LEFT:
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::MARK:
    case JoinType::SINGLE:
      return child_idx == 0;
    case JoinType::RIGHT:
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
      return child_idx == 1;
    case JoinType::OUTER:
    case JoinType::INVALID:
      return false;
  }
  return false;
}

optional_ptr<LogicalCTE> NotNullExpressionAnalyzer::FindCTE(
  TableIndex cte_index) {
  if (!plan_root) {
    return nullptr;
  }
  std::vector<std::reference_wrapper<LogicalOperator>> operators;
  operators.push_back(*plan_root);
  while (!operators.empty()) {
    auto& op = operators.back().get();
    operators.pop_back();
    if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
        downCast<LogicalCTE>(op).table_index == cte_index) {
      return downCast<LogicalCTE>(op);
    }
    for (auto& child : op.children) {
      operators.push_back(*child);
    }
  }
  return nullptr;
}

bool NotNullExpressionAnalyzer::IsNotNull(LogicalOperator& op,
                                          const Expression& expr,
                                          std::vector<TableIndex>& seen_ctes) {
  if (through_expressions && BoundCastExpression::IsCast(expr) &&
      !expr.CanThrow()) {
    auto& cast = downCast<BoundFunctionExpression>(expr);
    if (!BoundCastExpression::IsTryCast(cast) &&
        IsNotNull(op, BoundCastExpression::Child(cast), seen_ctes)) {
      return true;
    }
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      auto& projection = downCast<LogicalProjection>(op);
      if (projection.children.size() != 1) {
        return false;
      }
      ColumnBinding binding;
      if (!GetColumnRefBinding(expr, binding)) {
        return false;
      }
      auto projection_bindings = projection.GetColumnBindings();
      for (idx_t idx = 0; idx < projection_bindings.size(); idx++) {
        if (projection_bindings[idx] == binding) {
          return IsNotNull(*projection.children[0],
                           *projection.expressions[idx], seen_ctes);
        }
      }
      return false;
    }
    case LogicalOperatorType::LOGICAL_FILTER: {
      auto& filter = downCast<LogicalFilter>(op);
      for (auto& filter_expr : filter.expressions) {
        if (FilterRejectsNull(*filter_expr, expr, through_expressions)) {
          return true;
        }
      }
      return filter.children.size() == 1 &&
             IsNotNull(*filter.children[0], expr, seen_ctes);
    }
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalComparisonJoin>(op);
      if (join.children.size() != 2) {
        return false;
      }
      ColumnBinding binding;
      if (!GetColumnRefBinding(expr, binding)) {
        return false;
      }
      auto output_bindings = join.GetColumnBindings();
      if (!absl::c_linear_search(output_bindings, binding)) {
        return false;
      }
      optional_idx binding_child;
      for (idx_t child_idx = 0; child_idx < join.children.size(); child_idx++) {
        auto child_bindings = join.children[child_idx]->GetColumnBindings();
        if (!absl::c_linear_search(child_bindings, binding)) {
          continue;
        }
        if (binding_child.IsValid()) {
          return false;
        }
        binding_child = child_idx;
      }
      if (!binding_child.IsValid() ||
          !JoinOutputPreservesChildNonNullability(join.join_type,
                                                  binding_child.GetIndex())) {
        return false;
      }
      return IsNotNull(*join.children[binding_child.GetIndex()], expr,
                       seen_ctes);
    }
    case LogicalOperatorType::LOGICAL_GET: {
      ColumnBinding binding;
      if (!GetColumnRefBinding(expr, binding)) {
        return false;
      }
      auto& get = downCast<LogicalGet>(op);
      if (binding.table_index != get.table_index) {
        return false;
      }
      if (get.table_filters.HasFilter(binding.column_index)) {
        auto column_expr = std::make_unique<BoundColumnRefExpression>(
          expr.GetReturnType(), binding);
        auto filter_expr =
          get.table_filters.GetFilterByColumnIndex(binding.column_index)
            .ToExpression(*column_expr);
        if (FilterRejectsNull(*filter_expr, expr, through_expressions)) {
          return true;
        }
      }
      auto& column_index = get.GetColumnIndex(binding);
      if (!column_index.HasPrimaryIndex() || column_index.HasChildren() ||
          column_index.IsVirtualColumn() ||
          column_index.GetPrimaryIndex() == DConstants::INVALID_INDEX) {
        return false;
      }
      const auto stats = RelationStatisticsHelper::GetColumnStatistics(
        get, context, column_index);
      // unknown statistics must not count as proof of non-nullability
      return stats && stats->CanHaveNoNull() && !stats->CanHaveNull();
    }
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      ColumnBinding binding;
      if (!GetColumnRefBinding(expr, binding)) {
        return false;
      }
      auto& cte_ref = downCast<LogicalCTERef>(op);
      if (binding.table_index != cte_ref.table_index ||
          absl::c_linear_search(seen_ctes, cte_ref.cte_index)) {
        return false;
      }
      auto cte = FindCTE(cte_ref.cte_index);
      if (!cte || cte->children.empty()) {
        return false;
      }
      auto column_index = binding.column_index.GetIndex();
      auto& cte_source = *cte->children[0];
      auto source_bindings = cte_source.GetColumnBindings();
      if (column_index >= source_bindings.size() ||
          column_index >= cte_source.types.size()) {
        return false;
      }
      seen_ctes.push_back(cte_ref.cte_index);
      auto source_expr = BoundColumnRefExpression(
        cte_source.types[column_index], source_bindings[column_index]);
      auto result = IsNotNull(cte_source, source_expr, seen_ctes);
      seen_ctes.pop_back();
      return result;
    }
    default:
      return false;
  }
}

bool NotNullExpressionAnalyzer::IsNotNull(LogicalOperator& op,
                                          const Expression& expr) {
  std::vector<TableIndex> seen_ctes;
  return IsNotNull(op, expr, seen_ctes);
}

}  // namespace duckdb
