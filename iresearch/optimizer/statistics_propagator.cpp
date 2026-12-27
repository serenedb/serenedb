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

#include "iresearch/optimizer/statistics_propagator.hpp"

#include <absl/time/clock.h>

#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/optimizer/compressed_materialization.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_copy_to_file.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_join.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/planner/operator/logical_positional_join.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_secure_view.hpp"
#include "iresearch/planner/operator/logical_set_operation.hpp"
#include "iresearch/planner/operator/logical_top_n.hpp"
#include "iresearch/planner/operator/logical_window.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

StatisticsPropagator::StatisticsPropagator(
  Optimizer& optimizer_p, std::unique_ptr<LogicalOperator>& root_p,
  StatisticsPropagationMode mode_p)
  : optimizer(optimizer_p),
    context(optimizer.context),
    mode(mode_p),
    root(root_p) {
  root->ResolveOperatorTypes();
}

void StatisticsPropagator::ReplaceWithEmptyResult(
  std::unique_ptr<LogicalOperator>& node) {
  node = std::make_unique<LogicalEmptyResult>(std::move(node));
  node->ResolveOperatorTypes();
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateChildren(
  LogicalOperator& node, std::unique_ptr<LogicalOperator>& node_ptr) {
  for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx++) {
    PropagateStatistics(node.children[child_idx]);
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
    case LogicalOperatorType::LOGICAL_DELIM_JOIN:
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
  path.push_back(node_ptr);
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
#ifdef D_ASSERT_IS_ENABLED
  auto return_type = expr->GetReturnType();
#endif
  auto stats = PropagateExpression(*expr, expr);
  D_ASSERT(expr->GetReturnType() != return_type ||
           expr->GetReturnType().EqualsIncludingCollation(return_type));
  if (!stats || expr->IsVolatile()) {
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
