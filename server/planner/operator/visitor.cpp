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

#include "server/planner/operator/visitor.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/list.hpp"
#include "server/planner/operator/list.hpp"
#include "server/planner/operator/spatial_join.hpp"
#include "server/planner/subquery/column_binding_layout.hpp"

namespace duckdb {

void LogicalOperatorVisitor::VisitOperator(
  std::unique_ptr<LogicalOperator>& op) {
  VisitOperator(*op);
}

void LogicalOperatorVisitor::VisitOperator(LogicalOperator& op) {
  VisitOperatorChildren(op);
  VisitOperatorExpressions(op);
}

void LogicalOperatorVisitor::VisitOperatorChildren(LogicalOperator& op) {
  StackDepth::Check();
  for (idx_t child_index = 0; child_index < op.children.size(); child_index++) {
    VisitChild(op, child_index);
  }
}

void LogicalOperatorVisitor::VisitChild(LogicalOperator& op,
                                        const idx_t child_index) {
  RewriteChild(op, child_index, [&](std::unique_ptr<LogicalOperator>& child) {
    VisitOperator(child);
  });
}

optional_ptr<std::vector<ProjectionIndex>>
LogicalOperatorVisitor::GetProjectionMap(LogicalOperator& op,
                                         idx_t child_index) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_SPATIAL_JOIN:
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN: {
      auto& join = downCast<LogicalJoin>(op);
      return child_index == 0 ? optional_ptr<std::vector<ProjectionIndex>>(
                                  join.left_projection_map)
                              : optional_ptr<std::vector<ProjectionIndex>>(
                                  join.right_projection_map);
    }
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      return downCast<LogicalOrder>(op).projection_map;
    case LogicalOperatorType::LOGICAL_TOP_N:
      return downCast<LogicalTopN>(op).projection_map;
    case LogicalOperatorType::LOGICAL_FILTER:
      return downCast<LogicalFilter>(op).projection_map;
    default:
      return nullptr;
  }
}

void LogicalOperatorVisitor::ClearProjectionMaps(LogicalOperator& op) {
  for (idx_t child_index = 0; child_index < op.children.size(); child_index++) {
    if (auto projection_map = GetProjectionMap(op, child_index)) {
      projection_map->clear();
    }
    ClearProjectionMaps(*op.children[child_index]);
  }
}

void LogicalOperatorVisitor::RemapProjectionMap(
  std::vector<ProjectionIndex>& projection_map,
  const std::vector<ColumnBinding>& child_bindings_before,
  const std::vector<ColumnBinding>& child_bindings_after) {
  if (projection_map.empty() || child_bindings_before == child_bindings_after) {
    return;
  }
  const ColumnBindingLayout layout(child_bindings_after);
  for (auto& selected : projection_map) {
    const auto position =
      layout.TryGetPosition(child_bindings_before[selected.GetIndex()]);
    if (!position.IsValid()) {
      projection_map.clear();
      return;
    }
    selected = ProjectionIndex(position.GetIndex());
  }
}

ChildSelection::ChildSelection(LogicalOperator& op, idx_t child_index)
  : ChildSelection(op, child_index, op.children[child_index]) {}

ChildSelection::ChildSelection(
  LogicalOperator& op, idx_t child_index,
  const std::unique_ptr<LogicalOperator>& new_child_p)
  : projection_map(LogicalOperatorVisitor::GetProjectionMap(op, child_index)),
    new_child(new_child_p) {
  if (projection_map && projection_map->empty()) {
    projection_map = nullptr;
  }
  if (projection_map) {
    bindings_before = op.children[child_index]->GetColumnBindings();
  }
}

void ChildSelection::Restore() {
  if (!projection_map || projection_map->empty()) {
    return;
  }
  auto bindings_after = new_child->GetColumnBindings();
  LogicalOperatorVisitor::RemapProjectionMap(*projection_map, bindings_before,
                                             bindings_after);
  bindings_before = std::move(bindings_after);
}

void LogicalOperatorVisitor::RewriteChild(
  LogicalOperator& op, const idx_t child_index,
  absl::FunctionRef<void(std::unique_ptr<LogicalOperator>&)> rewrite) {
  ChildSelection selection(op, child_index);
  rewrite(op.children[child_index]);
  selection.Restore();
}

template<typename OPERATOR, typename FUNC>
static void EnumerateOperatorExpressions(OPERATOR& op, const FUNC& callback) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET: {
      auto& get = downCast<LogicalExpressionGet>(op);
      for (auto& expr_list : get.expressions) {
        for (auto& expr : expr_list) {
          callback(&expr);
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_ORDER_BY: {
      auto& order = downCast<LogicalOrder>(op);
      for (auto& node : order.orders) {
        callback(&node.expression);
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_TOP_N: {
      auto& order = downCast<LogicalTopN>(op);
      for (auto& node : order.orders) {
        callback(&node.expression);
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE: {
      auto& rec = downCast<LogicalRecursiveCTE>(op);

      for (auto& target : rec.key_targets) {
        callback(&target);
      }
      for (auto& aggregate : rec.payload_aggregates) {
        callback(&aggregate);
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
        auto& join = downCast<LogicalDependentJoin>(op);
        if (join.condition) {
          callback(&join.condition);
        }
        for (auto& expr : join.domain_columns) {
          callback(&expr);
        }
      }
      auto& join = downCast<LogicalComparisonJoin>(op);
      for (auto& cond : join.conditions) {
        if (cond.IsComparison()) {
          callback(&cond.LeftReference());
          callback(&cond.RightReference());
        } else {
          callback(&cond.JoinExpressionReference());
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN: {
      auto& join = downCast<LogicalAnyJoin>(op);
      callback(&join.condition);
      break;
    }
    case LogicalOperatorType::LOGICAL_SPATIAL_JOIN: {
      auto& conditions = downCast<LogicalSpatialJoin>(op).conditions;
      for (auto* side : {&conditions.left, &conditions.right}) {
        callback(&side->shape);
        if (side->distance) {
          callback(&side->distance);
        }
      }
      for (auto* group :
           {&conditions.cheap, &conditions.costly, &conditions.counted}) {
        for (auto& condition : *group) {
          callback(&condition);
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_LIMIT: {
      auto& limit = downCast<LogicalLimit>(op);
      if (limit.limit_val.GetExpression()) {
        callback(&limit.limit_val.GetExpression());
      }
      if (limit.offset_val.GetExpression()) {
        callback(&limit.offset_val.GetExpression());
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      auto& aggr = downCast<LogicalAggregate>(op);
      for (auto& group : aggr.groups) {
        callback(&group);
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_MERGE_INTO: {
      auto& merge_into = downCast<LogicalMergeInto>(op);
      for (auto& entry : merge_into.actions) {
        for (auto& action : entry.second) {
          if (action->condition) {
            callback(&action->condition);
          }
          for (auto& expr : action->expressions) {
            callback(&expr);
          }
        }
      }
      break;
    }
    default:
      break;
  }
  for (auto& expression : op.expressions) {
    callback(&expression);
  }
}

void LogicalOperatorVisitor::EnumerateExpressions(
  LogicalOperator& op,
  const std::function<void(std::unique_ptr<Expression>* child)>& callback) {
  EnumerateOperatorExpressions(op, callback);
}

void LogicalOperatorVisitor::EnumerateExpressions(
  const LogicalOperator& op,
  const std::function<void(const std::unique_ptr<Expression>* child)>&
    callback) {
  EnumerateOperatorExpressions(op, callback);
}

void LogicalOperatorVisitor::VisitOperatorExpressions(LogicalOperator& op) {
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* child) { VisitExpression(child); });
}

void LogicalOperatorVisitor::VisitExpression(
  std::unique_ptr<Expression>* expression) {
  auto& expr = **expression;
  std::unique_ptr<Expression> result;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_AGGREGATE:
      result =
        VisitReplace(downCast<BoundAggregateExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_CASE:
      result = VisitReplace(downCast<BoundCaseExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_COLUMN_REF:
      result =
        VisitReplace(downCast<BoundColumnRefExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_CONJUNCTION:
      result =
        VisitReplace(downCast<BoundConjunctionExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_CONSTANT:
      result =
        VisitReplace(downCast<BoundConstantExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_FUNCTION:
      result =
        VisitReplace(downCast<BoundFunctionExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_LAMBDA:
      result = VisitReplace(downCast<BoundLambdaExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_SUBQUERY:
      result =
        VisitReplace(downCast<BoundSubqueryExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_OPERATOR:
      result =
        VisitReplace(downCast<BoundOperatorExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_PARAMETER:
      result =
        VisitReplace(downCast<BoundParameterExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_REF:
      result =
        VisitReplace(downCast<BoundReferenceExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_DEFAULT:
      result = VisitReplace(downCast<BoundDefaultExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_WINDOW:
      result = VisitReplace(downCast<BoundWindowExpression>(expr), expression);
      break;
    case ExpressionClass::BOUND_UNNEST:
      result = VisitReplace(downCast<BoundUnnestExpression>(expr), expression);
      break;
    default:
      throw InternalException(
        "Unrecognized expression type in logical operator visitor");
  }
  if (result) {
    *expression = std::move(result);
  } else {
    // visit the children of this node
    VisitExpressionChildren(expr);
  }
}

void LogicalOperatorVisitor::VisitExpressionChildren(Expression& expr) {
  ExpressionIterator::EnumerateChildren(
    expr, [&](std::unique_ptr<Expression>& expr) { VisitExpression(&expr); });
}

// these are all default methods that can be overridden
// we don't care about coverage here
// LCOV_EXCL_START
std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundAggregateExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundCaseExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundColumnRefExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundConjunctionExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundConstantExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundLambdaExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundDefaultExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundFunctionExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundOperatorExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundParameterExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundReferenceExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundSubqueryExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundWindowExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

std::unique_ptr<Expression> LogicalOperatorVisitor::VisitReplace(
  BoundUnnestExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return nullptr;
}

// LCOV_EXCL_STOP

}  // namespace duckdb
