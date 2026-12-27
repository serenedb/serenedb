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

#include "iresearch/optimizer/window_self_join.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/function/aggregate_state.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/expression_binder/base_select_binder.hpp"
#include "iresearch/planner/logical_operator_deep_copy.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_window.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

class VolatileExpressionCounter : public LogicalOperatorVisitor {
 public:
  static idx_t HasVolatiles(LogicalOperator& op) {
    VolatileExpressionCounter counter;
    counter.VisitOperator(op);
    return counter.volatiles;
  }

  VolatileExpressionCounter() {}

  void VisitExpression(std::unique_ptr<Expression>* expression) override {
    volatiles += (*expression)->IsVolatile();
    LogicalOperatorVisitor::VisitExpression(expression);
  }

  idx_t volatiles = 0;
};

static bool FrameOrderIsRedundant(const BoundWindowExpression& w_expr) {
  if (w_expr.ArgOrders().empty()) {
    return false;
  }
  std::vector<std::reference_wrapper<Expression>> orders;
  orders.reserve(w_expr.ArgOrders().size());
  for (auto& order : w_expr.ArgOrders()) {
    orders.emplace_back(*order.expression);
  }
  return absl::c_all_of(w_expr.GetChildren(), [&](const auto& argument) {
    return BaseSelectBinder::IsFunctionallyDependent(argument, orders);
  });
}

static bool IsOrderableDistinctAggregate(const BoundWindowExpression& w_expr) {
  // If the aggregate is order-sensitive and distinct,
  // then the ORDER BYs need to be functional dependencies of the arguments.
  auto agg_func = *w_expr.AggregateFunction();
  if (agg_func.GetOrderDependent() !=
        AggregateOrderDependent::ORDER_DEPENDENT ||
      !w_expr.Distinct()) {
    return true;
  }

  const auto& arguments = w_expr.GetChildren();
  std::vector<std::reference_wrapper<Expression>> arg_refs;
  arg_refs.reserve(arguments.size());
  for (auto& arg : arguments) {
    arg_refs.emplace_back(*arg);
  }
  const auto in_arguments = [&](const BoundOrderByNode& order) {
    return BaseSelectBinder::IsFunctionallyDependent(order.expression,
                                                     arg_refs);
  };
  return absl::c_all_of(w_expr.ArgOrders(), in_arguments) &&
         (FrameOrderIsRedundant(w_expr) ||
          absl::c_all_of(w_expr.OrderBy(), in_arguments));
}

static std::unique_ptr<Expression> TranslateAggregate(
  ClientContext& client, const BoundWindowExpression& w_expr) {
  auto agg_func = *w_expr.AggregateFunction();
  std::unique_ptr<FunctionData> bind_info;
  if (w_expr.BindInfo()) {
    bind_info = w_expr.BindInfo()->Copy();
  } else {
    bind_info = nullptr;
  }

  std::vector<std::unique_ptr<Expression>> children;
  for (auto& child : w_expr.GetChildren()) {
    auto child_copy = child->Copy();
    children.push_back(std::move(child_copy));
  }

  std::unique_ptr<Expression> filter;
  if (w_expr.Filter()) {
    filter = w_expr.Filter()->Copy();
  }

  const auto aggr_type =
    w_expr.Distinct() ? AggregateType::DISTINCT : AggregateType::NON_DISTINCT;
  const auto aggr_ordered =
    (agg_func.GetOrderDependent() == AggregateOrderDependent::ORDER_DEPENDENT);
  auto result = std::make_unique<BoundAggregateExpression>(
    std::move(agg_func), std::move(children), std::move(filter),
    std::move(bind_info), aggr_type);

  if (!aggr_ordered) {
    // ORDER BY is a NOP, so drop it.
    return std::move(result);
  }

  if (w_expr.ArgOrders().empty() && w_expr.OrderBy().empty()) {
    return std::move(result);
  }
  result->GetOrderBysMutable() = std::make_unique<BoundOrderModifier>();
  auto& orders = result->GetOrderBysMutable()->orders;
  for (auto& order : w_expr.ArgOrders()) {
    orders.emplace_back(order.Copy());
  }
  if (!FrameOrderIsRedundant(w_expr)) {
    for (auto& order : w_expr.OrderBy()) {
      orders.emplace_back(order.Copy());
    }
  }
  return std::move(result);
}

WindowSelfJoinOptimizer::WindowSelfJoinOptimizer(Optimizer& optimizer)
  : optimizer(optimizer) {}

std::unique_ptr<LogicalOperator> WindowSelfJoinOptimizer::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  ColumnBindingReplacer replacer;
  op = OptimizeInternal(std::move(op), replacer);
  if (!replacer.replacement_bindings.empty()) {
    replacer.VisitOperator(*op);
  }
  return op;
}

bool WindowSelfJoinOptimizer::CanOptimize(
  const BoundWindowExpression& w_expr,
  const BoundWindowExpression& w_expr0) const {
  if (w_expr.GetExpressionType() != ExpressionType::WINDOW_AGGREGATE) {
    return false;
  }
  // We can only accept ORDER BY clauses if the frame is the entire partition
  // In that case, we will have to move the ordering clauses into the aggregate.
  // ROWS framing is excluded because the frame depends on physical row position
  // even without ORDER BY.
  switch (w_expr.WindowStart()) {
    case WindowBoundary::UNBOUNDED_PRECEDING:
      break;
    case WindowBoundary::CURRENT_ROW_RANGE:
    case WindowBoundary::CURRENT_ROW_GROUPS:
      if (!w_expr.OrderBy().empty()) {
        return false;
      }
      break;
    default:
      return false;
  }

  switch (w_expr.WindowEnd()) {
    case WindowBoundary::UNBOUNDED_FOLLOWING:
      break;
    case WindowBoundary::CURRENT_ROW_RANGE:
    case WindowBoundary::CURRENT_ROW_GROUPS:
      if (!w_expr.OrderBy().empty()) {
        return false;
      }
      break;
    default:
      return false;
  }
  if (w_expr.WindowExclude() != WindowExcludeMode::NO_OTHER) {
    return false;
  }
  if (!w_expr.PartitionsAreEquivalent(w_expr0)) {
    return false;
  }

  if (!IsOrderableDistinctAggregate(w_expr)) {
    return false;
  }

  return true;
}

bool WindowSelfJoinOptimizer::CanOptimize(const LogicalOperator& op) {
  StackDepth::Check();
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET:
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
    case LogicalOperatorType::LOGICAL_FILTER:
      if (!op.children.empty()) {
        return CanOptimize(*op.children[0]);
      }
      return true;
    default:
      break;
  }
  return false;
}

std::unique_ptr<LogicalOperator> WindowSelfJoinOptimizer::OptimizeInternal(
  std::unique_ptr<LogicalOperator> op, ColumnBindingReplacer& replacer) {
  StackDepth::Check();
  if (op->type == LogicalOperatorType::LOGICAL_WINDOW) {
    auto& window = downCast<LogicalWindow>(*op);

    // Check recursively
    window.children[0] =
      OptimizeInternal(std::move(window.children[0]), replacer);

    // We cannot perform self-join when there are volatile functions below us.
    if (VolatileExpressionCounter::HasVolatiles(window)) {
      return op;
    }

    if (!CanOptimize(*window.children[0])) {
      return op;
    }

    auto& w_expr0 = downCast<BoundWindowExpression>(*window.expressions[0]);
    for (auto& expr : window.expressions) {
      auto& w_expr = downCast<BoundWindowExpression>(*expr);
      if (!CanOptimize(w_expr, w_expr0)) {
        return op;
      }
    }
    auto& partitions = w_expr0.Partitions();

    // --- Transformation ---
    // Reuse the LogicalOperatorDeepCopy from CTE inlining, as the copying
    // requirements are similar (copying an operator subtree and replacing table
    // indices)
    LogicalOperatorDeepCopy deep_copy(optimizer.binder);
    auto copy_child = deep_copy.DeepCopy(*window.children[0]);
    if (!copy_child) {
      return op;
    }

    // We statically know that the copy child has the same column bindings as
    // the original child, just with different table indices. So we can prepare
    // a replacer with the correct binding replacements to avoid having to
    // resolve anything again later on.
    ColumnBindingReplacer local_replacer;
    auto old_bindings = window.children[0]->GetColumnBindings();
    auto new_bindings = copy_child->GetColumnBindings();
    std::vector<ReplacementBinding> binding_replacements;
    for (idx_t i = 0; i < old_bindings.size(); ++i) {
      binding_replacements.emplace_back(old_bindings[i], new_bindings[i]);
    }
    local_replacer.replacement_bindings = std::move(binding_replacements);

    auto original_child = std::move(window.children[0]);

    auto aggregate_index = optimizer.binder.GenerateTableIndex();
    auto group_index = optimizer.binder.GenerateTableIndex();

    std::vector<std::unique_ptr<Expression>> groups;
    std::vector<std::unique_ptr<Expression>> aggregates;

    // Create Aggregate Operator
    for (auto& part : partitions) {
      auto part_copy = part->Copy();
      groups.push_back(std::move(part_copy));
    }

    for (auto& expr : window.expressions) {
      auto& w_expr = downCast<BoundWindowExpression>(*expr);
      aggregates.emplace_back(
        TranslateAggregate(optimizer.GetContext(), w_expr));
    }

    // args: group_index, aggregate_index, ...
    auto agg_op = std::make_unique<LogicalAggregate>(
      group_index, aggregate_index, std::move(aggregates));

    agg_op->groups = std::move(groups);
    agg_op->children.push_back(std::move(copy_child));
    local_replacer.VisitOperator(*agg_op);
    agg_op->ResolveOperatorTypes();

    if (agg_op->types.size() <= agg_op->groups.size()) {
      throw InternalException("LogicalAggregate types size mismatch");
    }

    // Inner Join on the partition keys, or cross join against the aggregate
    std::unique_ptr<LogicalOperator> join;
    if (partitions.empty()) {
      join = LogicalCrossProduct::Create(std::move(original_child),
                                         std::move(agg_op));
    } else {
      auto cjoin = std::make_unique<LogicalComparisonJoin>(JoinType::INNER);
      for (size_t i = 0; i < partitions.size(); ++i) {
        auto left_expr = partitions[i]->Copy();
        auto right_expr = std::make_unique<BoundColumnRefExpression>(
          partitions[i]->GetReturnType(),
          ColumnBinding(group_index, ProjectionIndex(i)));
        cjoin->conditions.push_back(
          JoinCondition(std::move(left_expr), std::move(right_expr),
                        ExpressionType::COMPARE_NOT_DISTINCT_FROM));
      }
      join = std::move(cjoin);
      join->children.push_back(std::move(original_child));
      join->children.push_back(std::move(agg_op));
    }
    join->ResolveOperatorTypes();

    // Replace aggregate bindings
    // Old window column: (window.window_index, x)
    // New constant column: (aggregate_index, x)
    for (idx_t column_index = 0; column_index < window.expressions.size();
         ++column_index) {
      ColumnBinding old_binding(window.window_index,
                                ProjectionIndex(column_index));
      ColumnBinding new_binding(aggregate_index, ProjectionIndex(column_index));
      replacer.replacement_bindings.emplace_back(old_binding, new_binding);
    }

    return join;
  } else if (!op->children.empty()) {
    for (auto& child : op->children) {
      child = OptimizeInternal(std::move(child), replacer);
    }
  }
  return op;
}

}  // namespace duckdb
