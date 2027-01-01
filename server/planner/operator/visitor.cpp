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

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/default.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/expression/unnest.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/dependent_join.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/merge_into.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/recursive_cte.hpp"
#include "server/planner/operator/spatial_join.hpp"
#include "server/planner/operator/top_n.hpp"
#include "server/planner/subquery/column_binding_layout.hpp"

namespace duckdb {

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
  EnumerateOperators(op, [](LogicalOperator& op) {
    for (idx_t i = 0; i < op.children.size(); i++) {
      if (auto projection_map = GetProjectionMap(op, i)) {
        projection_map->clear();
      }
    }
    if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
      downCast<LogicalAggregate>(op).unread_groups.clear();
    }
  });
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

template<typename NODES, typename FUNC>
static bool AnyOf(NODES& nodes, const FUNC& callback) {
  for (auto& node : nodes) {
    if (callback(node)) {
      return true;
    }
  }
  return false;
}

template<typename OPERATOR, typename FUNC>
static bool AnyOwnExpression(OPERATOR& op, const FUNC& callback) {
  const auto any = [&](auto& nodes) {
    return AnyOf(nodes, [&](auto& node) {
      if constexpr (requires { node.expression; }) {
        return callback(&node.expression);
      } else {
        return callback(&node);
      }
    });
  };
  const auto is_set = [&](auto& expression) {
    return expression && callback(&expression);
  };
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
      return AnyOf(downCast<LogicalExpressionGet>(op).expressions, any);
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      return any(downCast<LogicalOrder>(op).orders);
    case LogicalOperatorType::LOGICAL_TOP_N:
      return any(downCast<LogicalTopN>(op).orders);
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE: {
      auto& rec = downCast<LogicalRecursiveCTE>(op);
      return any(rec.key_targets) || any(rec.payload_aggregates);
    }
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
        auto& join = downCast<LogicalDependentJoin>(op);
        if (is_set(join.condition) || any(join.domain_columns)) {
          return true;
        }
      }
      return AnyOf(downCast<LogicalComparisonJoin>(op).conditions,
                   [&](auto& cond) {
                     return cond.IsComparison()
                              ? callback(&cond.LeftReference()) ||
                                  callback(&cond.RightReference())
                              : callback(&cond.JoinExpressionReference());
                   });
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      return callback(&downCast<LogicalAnyJoin>(op).condition);
    case LogicalOperatorType::LOGICAL_SPATIAL_JOIN: {
      auto& conditions = downCast<LogicalSpatialJoin>(op).conditions;
      const auto of_side = [&](auto& side) {
        return callback(&side.shape) || is_set(side.distance);
      };
      return of_side(conditions.left) || of_side(conditions.right) ||
             any(conditions.cheap) || any(conditions.costly) ||
             any(conditions.counted);
    }
    case LogicalOperatorType::LOGICAL_LIMIT: {
      auto& limit = downCast<LogicalLimit>(op);
      return is_set(limit.limit_val.GetExpression()) ||
             is_set(limit.offset_val.GetExpression());
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return any(downCast<LogicalAggregate>(op).groups);
    case LogicalOperatorType::LOGICAL_MERGE_INTO:
      return AnyOf(downCast<LogicalMergeInto>(op).actions, [&](auto& entry) {
        return AnyOf(entry.second, [&](auto& action) {
          return is_set(action->condition) || any(action->shared) ||
                 any(action->expressions);
        });
      });
    default:
      return false;
  }
}

template<typename OPERATOR, typename FUNC>
static bool AnyOperatorExpression(OPERATOR& op, const FUNC& callback) {
  return AnyOwnExpression(op, callback) ||
         AnyOf(op.expressions,
               [&](auto& expression) { return callback(&expression); });
}

void LogicalOperatorVisitor::EnumerateExpressions(
  LogicalOperator& op,
  absl::FunctionRef<void(std::unique_ptr<Expression>* child)> callback) {
  AnyOperatorExpression(op, [&](auto* child) {
    callback(child);
    return false;
  });
}

void LogicalOperatorVisitor::EnumerateExpressions(
  const LogicalOperator& op,
  absl::FunctionRef<void(const std::unique_ptr<Expression>* child)> callback) {
  AnyOperatorExpression(op, [&](auto* child) {
    callback(child);
    return false;
  });
}

bool LogicalOperatorVisitor::AnyExpression(
  const LogicalOperator& op,
  absl::FunctionRef<bool(const Expression& expr)> predicate) {
  return AnyOperatorExpression(op,
                               [&](const std::unique_ptr<Expression>* child) {
                                 return predicate(**child);
                               });
}

bool LogicalOperatorVisitor::AnyOperator(
  const LogicalOperator& op,
  absl::FunctionRef<bool(const LogicalOperator& op)> predicate) {
  StackDepth::Check();
  return predicate(op) || absl::c_any_of(op.children, [&](const auto& child) {
           return child && AnyOperator(*child, predicate);
         });
}

template<typename OPERATOR, typename FUNC>
static void EnumerateAllOperators(OPERATOR& op, const FUNC& callback) {
  StackDepth::Check();
  callback(op);
  for (auto& child : op.children) {
    if (child) {
      EnumerateAllOperators<OPERATOR>(*child, callback);
    }
  }
}

void LogicalOperatorVisitor::EnumerateOperators(
  LogicalOperator& op, absl::FunctionRef<void(LogicalOperator& op)> callback) {
  EnumerateAllOperators(op, callback);
}

void LogicalOperatorVisitor::EnumerateOperators(
  const LogicalOperator& op,
  absl::FunctionRef<void(const LogicalOperator& op)> callback) {
  EnumerateAllOperators(op, callback);
}

bool LogicalOperatorVisitor::Contains(const LogicalOperator& op,
                                      LogicalOperatorType type) {
  return AnyOperator(
    op, [&](const LogicalOperator& child) { return child.type == type; });
}

optional_ptr<LogicalOperator> LogicalOperatorVisitor::FindParent(
  LogicalOperator& root, const LogicalOperator& target) {
  StackDepth::Check();
  for (auto& child : root.children) {
    if (child.get() == &target) {
      return root;
    }
    if (child) {
      if (auto parent = FindParent(*child, target)) {
        return parent;
      }
    }
  }
  return nullptr;
}

static bool IsReaderOf(const LogicalOperator& op, TableIndex cte_index) {
  return op.type == LogicalOperatorType::LOGICAL_CTE_REF &&
         downCast<LogicalCTERef>(op).cte_index == cte_index;
}

bool LogicalOperatorVisitor::ReadsCTE(const LogicalOperator& op,
                                      TableIndex cte_index) {
  return AnyOperator(op, [&](const LogicalOperator& child) {
    return IsReaderOf(child, cte_index);
  });
}

idx_t LogicalOperatorVisitor::CountCTEReaders(const LogicalOperator& op,
                                              TableIndex cte_index) {
  idx_t count = 0;
  EnumerateOperators(op, [&](const LogicalOperator& child) {
    count += IsReaderOf(child, cte_index);
  });
  return count;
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unrecognized expression type in logical operator visitor"));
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
