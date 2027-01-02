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

#include "server/optimizer/statistics_propagator.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/time/clock.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/optimizer/compressed_materialization.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/copy_to_file.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/positional_join.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/operator/set_operation.hpp"
#include "server/planner/operator/top_n.hpp"
#include "server/planner/operator/window.hpp"

namespace duckdb {

StatisticsPropagator::StatisticsPropagator(
  Optimizer& optimizer_p, std::unique_ptr<LogicalOperator>& root_p,
  StatisticsPropagationMode mode_p)
  : optimizer(optimizer_p),
    context(optimizer.context),
    root(root_p),
    mode(mode_p) {
  root->ResolveOperatorTypes();
}

void StatisticsPropagator::ReplaceWithEmptyResult(
  std::unique_ptr<LogicalOperator>& node) {
  node = std::make_unique<LogicalEmptyResult>(std::move(node));
  node->ResolveOperatorTypes();
  emptied_operators = true;
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateChildren(
  LogicalOperator& node, std::unique_ptr<LogicalOperator>& node_ptr) {
  for (auto& child : node.children) {
    PropagateStatistics(child);
  }
  return nullptr;
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalOperator& node, std::unique_ptr<LogicalOperator>& node_ptr) {
  std::unique_ptr<NodeStatistics> result;
  const auto type = node.type;
  switch (type) {
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      result = PropagateStatistics(downCast<LogicalAggregate>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
      result = PropagateStatistics(downCast<LogicalCopyToFile>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      result =
        PropagateStatistics(downCast<LogicalCrossProduct>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_CTE_REF:
      result = PropagateStatistics(downCast<LogicalCTERef>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      result =
        PropagateStatistics(downCast<LogicalMaterializedCTE>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_FILTER:
      result = PropagateStatistics(downCast<LogicalFilter>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_GET:
      result = PropagateStatistics(downCast<LogicalGet>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_PROJECTION:
      result = PropagateStatistics(downCast<LogicalProjection>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      result = PropagateStatistics(downCast<LogicalSecureView>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_JOIN:
      result = PropagateStatistics(downCast<LogicalJoin>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_LIMIT:
      result = PropagateStatistics(downCast<LogicalLimit>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
      result =
        PropagateStatistics(downCast<LogicalPositionalJoin>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
      result =
        PropagateStatistics(downCast<LogicalSetOperation>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      result = PropagateStatistics(downCast<LogicalOrder>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_TOP_N:
      result = PropagateStatistics(downCast<LogicalTopN>(node), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_WINDOW:
      result = PropagateStatistics(downCast<LogicalWindow>(node), node_ptr);
      break;
    default:
      result = PropagateChildren(node, node_ptr);
  }

  switch (type) {
    case LogicalOperatorType::LOGICAL_GET:
    case LogicalOperatorType::LOGICAL_LIMIT:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
    case LogicalOperatorType::LOGICAL_TOP_N:
    case LogicalOperatorType::LOGICAL_WINDOW:
      break;
    default:
      whole_columns = false;
  }

  if (mode == StatisticsPropagationMode::FULL && uncompressed.get() != &node &&
      !optimizer.OptimizerDisabled(OptimizerType::COMPRESSED_MATERIALIZATION)) {
    // compress data based on statistics for materializing operators
    CompressedMaterialization compressed_materialization(
      optimizer, *root, statistics_map, types_resolved, removed_expressions,
      path);
    compressed_materialization.Compress(node_ptr);
  }

  return result;
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  std::unique_ptr<LogicalOperator>& node_ptr) {
  StackDepth::Check();
  path.emplace_back(node_ptr);
  auto result = PropagateStatistics(*node_ptr, node_ptr);
  path.pop_back();
  SDB_IF_FAILURE("slow_statistics_propagation") {
    absl::SleepFor(absl::Milliseconds(10));
  }
  context.InterruptCheck();
  return result;
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalCopyToFile& op, std::unique_ptr<LogicalOperator>& node_ptr) {
  auto stats = PropagateChildren(op, node_ptr);
  if (!op.function.copy_to_propagate_statistics || !op.bind_data ||
      op.children.empty()) {
    return stats;
  }
  auto bindings = op.children[0]->GetColumnBindings();
  std::vector<optional_ptr<BaseStatistics>> column_stats(bindings.size());
  for (idx_t i = 0; i < bindings.size(); i++) {
    auto entry = statistics_map.find(bindings[i]);
    if (entry != statistics_map.end()) {
      column_stats[i] = entry->second.get();
    }
  }
  CopyToPropagateStatsInput input{context, *op.bind_data, column_stats};
  op.function.copy_to_propagate_statistics(input);
  return stats;
}

std::vector<BaseStatistics> StatisticsPropagator::PropagateArguments(
  std::span<std::unique_ptr<Expression>> arguments) {
  std::vector<BaseStatistics> stats;
  stats.reserve(arguments.size());
  for (auto& argument : arguments) {
    if (auto stat = PropagateExpression(argument)) {
      stats.push_back(std::move(*stat));
    } else {
      stats.push_back(BaseStatistics::CreateUnknown(argument->GetReturnType()));
    }
  }
  return stats;
}

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(
  Expression& expr, std::unique_ptr<Expression>& expr_ptr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_AGGREGATE:
      return PropagateExpression(downCast<BoundAggregateExpression>(expr),
                                 expr_ptr);
    case ExpressionClass::BOUND_CASE:
      return PropagateExpression(downCast<BoundCaseExpression>(expr), expr_ptr);
    case ExpressionClass::BOUND_CONJUNCTION:
      return PropagateExpression(downCast<BoundConjunctionExpression>(expr),
                                 expr_ptr);
    case ExpressionClass::BOUND_FUNCTION:
      return PropagateExpression(downCast<BoundFunctionExpression>(expr),
                                 expr_ptr);
    case ExpressionClass::BOUND_CONSTANT:
      return PropagateExpression(downCast<BoundConstantExpression>(expr),
                                 expr_ptr);
    case ExpressionClass::BOUND_COLUMN_REF:
      return PropagateExpression(downCast<BoundColumnRefExpression>(expr),
                                 expr_ptr);
    case ExpressionClass::BOUND_OPERATOR:
      return PropagateExpression(downCast<BoundOperatorExpression>(expr),
                                 expr_ptr);
    case ExpressionClass::BOUND_REF:
      if (lambda_columns) {
        auto index = downCast<BoundReferenceExpression>(expr).Index();
        D_ASSERT(index < lambda_columns->size());
        return (*lambda_columns)[index].ToUnique();
      }
      break;
    default:
      break;
  }
  ExpressionIterator::EnumerateChildren(
    expr,
    [&](std::unique_ptr<Expression>& child) { PropagateExpression(child); });
  return nullptr;
}

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(
  std::unique_ptr<Expression>& expr) {
#ifdef DEBUG
  auto return_type = expr->GetReturnType();
#endif
  const auto outer_may_be_volatile = may_be_volatile;
  const absl::Cleanup restore = [&] {
    may_be_volatile = outer_may_be_volatile;
  };
  may_be_volatile = may_be_volatile && expr->IsVolatile();
  auto stats = PropagateExpression(*expr, expr);
  D_ASSERT(expr->GetReturnType() != return_type ||
           expr->GetReturnType().EqualsIncludingCollation(return_type));
  if (!stats || (may_be_volatile && expr->IsVolatile())) {
    return nullptr;
  }
  if (!whole_columns ||
      expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
    stats->ResetAdditiveStatistics();
  }
  SDB_IF_FAILURE("verify_stats") {
    expr->SetVerificationStats(stats->ToUnique());
  }
  return stats;
}

}  // namespace duckdb
