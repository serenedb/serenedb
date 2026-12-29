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

#include "server/optimizer/filter_pullup.hpp"

#include <absl/algorithm/container.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/subquery/column_binding_layout.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> FilterPullup::Rewrite(
  std::unique_ptr<LogicalOperator> op) {
  StackDepth::Check();
  switch (op->type) {
    case LogicalOperatorType::LOGICAL_FILTER:
      return PullupFilter(std::move(op));
    case LogicalOperatorType::LOGICAL_PROJECTION:
      return PullupProjection(std::move(op));
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      return PullupCrossProduct(std::move(op));
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
      return PullupJoin(std::move(op));
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_EXCEPT:
      return PullupSetOperation(std::move(op));
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return PullupAggregate(std::move(op));
    case LogicalOperatorType::LOGICAL_ORDER_BY: {
      // we can just pull directly through these operations without any
      // rewriting
      RewriteChild(*op, 0);
      return op;
    }
    default:
      return FinishPullup(std::move(op));
  }
}

void FilterPullup::RewriteChild(LogicalOperator& op, idx_t child_index) {
  LogicalOperatorVisitor::RewriteChild(
    op, child_index, [&](std::unique_ptr<LogicalOperator>& child) {
      child = Rewrite(std::move(child));
    });
  auto projection_map =
    LogicalOperatorVisitor::GetProjectionMap(op, child_index);
  if (!projection_map || projection_map->empty() ||
      filters_expr_pullup.empty()) {
    return;
  }
  const ColumnBindingLayout layout(
    op.children[child_index]->GetColumnBindings());
  for (auto& filter : filters_expr_pullup) {
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      *filter, [&](const BoundColumnRefExpression& colref) {
        const auto selected = layout.GetProjectionIndex(colref.Binding());
        if (!absl::c_linear_search(*projection_map, selected)) {
          projection_map->push_back(selected);
        }
      });
  }
}

std::unique_ptr<LogicalOperator> FilterPullup::PullupJoin(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_ANY_JOIN);
  auto& join = downCast<LogicalJoin>(*op);

  switch (join.join_type) {
    case JoinType::INNER:
      if (op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
        // We can only move filters through the left side of AsOf joins.
        return PullupFromLeft(std::move(op));
      } else {
        return PullupInnerJoin(std::move(op));
      }
    case JoinType::LEFT:
    case JoinType::ANTI:
    case JoinType::SEMI: {
      return PullupFromLeft(std::move(op));
    }
    default:
      // unsupported join type: call children pull up
      return FinishPullup(std::move(op));
  }
}

std::unique_ptr<LogicalOperator> FilterPullup::PullupInnerJoin(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(downCast<LogicalJoin>(*op).join_type == JoinType::INNER);
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_ANY_JOIN);

  // Get the filters from both sides of the join
  op = PullupBothSide(std::move(op));
  std::vector<std::unique_ptr<Expression>> expressions;
  if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
    expressions = std::move(op->expressions);
    op = std::move(op->children[0]);
  } else if (!can_pullup) {
    return op;  // No filters from below, and we can't pullup, stop.
  }

  // Also extract the filters of the joins
  switch (op->type) {
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& comp_join = downCast<LogicalComparisonJoin>(*op);
      for (auto& cond : comp_join.conditions) {
        expressions.push_back(JoinCondition::CreateExpression(std::move(cond)));
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN: {
      auto& any_join = downCast<LogicalAnyJoin>(*op);
      expressions.push_back(std::move(any_join.condition));
      break;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("PullupInnerJoin for LogicalOperatorType::",
                              magic_enum::enum_name(op->type)));
  }

  // Convert to cross product
  op = std::make_unique<LogicalCrossProduct>(std::move(op->children[0]),
                                             std::move(op->children[1]));
  if (can_pullup) {
    for (auto& expr : expressions) {
      filters_expr_pullup.push_back(std::move(expr));
    }
  } else {
    op = GeneratePullupFilter(std::move(op), expressions);
  }
  return op;
}

std::unique_ptr<LogicalOperator> FilterPullup::PullupCrossProduct(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
  return PullupBothSide(std::move(op));
}

std::unique_ptr<LogicalOperator> FilterPullup::GeneratePullupFilter(
  std::unique_ptr<LogicalOperator> child,
  std::vector<std::unique_ptr<Expression>>& expressions) {
  std::unique_ptr<LogicalFilter> filter = std::make_unique<LogicalFilter>();
  for (idx_t i = 0; i < expressions.size(); ++i) {
    filter->expressions.push_back(std::move(expressions[i]));
  }
  expressions.clear();
  filter->children.push_back(std::move(child));
  return std::move(filter);
}

std::unique_ptr<LogicalOperator> FilterPullup::FinishPullup(
  std::unique_ptr<LogicalOperator> op) {
  // unhandled type, first perform filter pushdown in its children
  for (idx_t i = 0; i < op->children.size(); i++) {
    FilterPullup pullup;
    pullup.RewriteChild(*op, i);
  }
  // now pull up any existing filters
  if (filters_expr_pullup.empty()) {
    // no filters to pull up
    return op;
  }
  return GeneratePullupFilter(std::move(op), filters_expr_pullup);
}

}  // namespace duckdb
