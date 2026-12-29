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

#include "server/optimizer/window_self_join.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/function/aggregate_state.hpp"
#include "server/optimizer/aggregate_rewrite_helper.hpp"
#include "server/optimizer/cte_inlining.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/expression_binder/base_select.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/deep_copy.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/window.hpp"

namespace duckdb {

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
  CorrelatedColumnBindingReplacer replacer;
  return OptimizeInternal(std::move(op), replacer);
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
  if (!w_expr.FramesArePartitions()) {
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
  for (idx_t i = 0; i < op->children.size(); i++) {
    LogicalOperatorVisitor::RewriteChild(
      *op, i, [&](std::unique_ptr<LogicalOperator>& child) {
        child = OptimizeInternal(std::move(child), replacer);
      });
  }
  if (!replacer.replacement_bindings.empty()) {
    replacer.VisitOperatorBindings(*op);
  }
  if (op->type != LogicalOperatorType::LOGICAL_WINDOW) {
    return op;
  }
  auto& window = downCast<LogicalWindow>(*op);
  auto& w_expr0 = downCast<BoundWindowExpression>(*window.expressions[0]);
  const auto can_optimize = [&](const std::unique_ptr<Expression>& expr) {
    return !expr->IsVolatile() &&
           CanOptimize(downCast<BoundWindowExpression>(*expr), w_expr0);
  };
  if (!CanOptimize(*window.children[0]) ||
      !absl::c_all_of(window.expressions, can_optimize)) {
    return op;
  }
  auto& partitions = w_expr0.Partitions();

  // --- Transformation ---
  auto input = std::move(window.children[0]);
  input->ResolveOperatorTypes();
  const auto input_bindings = input->GetColumnBindings();

  const auto cte_index = optimizer.binder.GenerateTableIndex();
  std::unique_ptr<LogicalOperator> shared_input;
  std::unique_ptr<LogicalOperator> aggregate_input;
  if (!CTEInlining::EndsInAggregate(*input)) {
    LogicalOperatorDeepCopy deep_copy(optimizer.binder);
    aggregate_input = deep_copy.TryDeepCopy(*input, PlanCopyRows::MUST_MATCH);
  }
  if (!aggregate_input) {
    const auto types = input->types;
    const auto names =
      AggregateRewriteHelper::GenerateColumnNames("window_input", types.size());
    const auto read_shared_input = [&] {
      return std::make_unique<LogicalCTERef>(
        optimizer.binder.GenerateTableIndex(), cte_index, types, names);
    };
    aggregate_input = read_shared_input();
    shared_input = std::exchange(input, read_shared_input());
    replacer.AddReplacements(input_bindings, input->GetColumnBindings());
  }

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
    aggregates.emplace_back(TranslateAggregate(optimizer.GetContext(), w_expr));
  }

  // args: group_index, aggregate_index, ...
  auto agg_op = std::make_unique<LogicalAggregate>(group_index, aggregate_index,
                                                   std::move(aggregates));

  agg_op->groups = std::move(groups);
  ColumnBindingReplacer aggregate_replacer;
  aggregate_replacer.AddReplacements(input_bindings,
                                     aggregate_input->GetColumnBindings());
  aggregate_replacer.VisitOperatorBindings(*agg_op);
  agg_op->children.push_back(std::move(aggregate_input));
  agg_op->ResolveOperatorTypes();

  if (agg_op->types.size() <= agg_op->groups.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("LogicalAggregate types size mismatch"));
  }

  // Inner Join on the partition keys, or cross join against the aggregate
  std::unique_ptr<LogicalOperator> result;
  if (partitions.empty()) {
    result = LogicalCrossProduct::Create(std::move(input), std::move(agg_op));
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
    replacer.VisitOperatorBindings(*cjoin);
    result = std::move(cjoin);
    result->children.push_back(std::move(input));
    result->children.push_back(std::move(agg_op));
  }
  if (shared_input) {
    const auto column_count = input_bindings.size();
    result = std::make_unique<LogicalMaterializedCTE>(
      Identifier(absl::StrCat("__window_input_cte_", cte_index.index)),
      cte_index, column_count, std::move(shared_input), std::move(result),
      CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
  }
  result->ResolveOperatorTypes();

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

  return result;
}

}  // namespace duckdb
