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
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static void DropGroupLimit(LogicalOperator& op) {
  auto child = &op;
  while (child->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    child = child->children[0].get();
  }
  if (child->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    downCast<LogicalAggregate>(*child).group_limit = GroupLimit();
  }
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalLimit& limit, std::unique_ptr<LogicalOperator>& node_ptr) {
  auto& child = *limit.children[0];
  if (child.type == LogicalOperatorType::LOGICAL_ORDER_BY &&
      LogicalGet::TopNConsumer(*child.children[0],
                               downCast<LogicalOrder>(child).orders.size(),
                               limit.limit_val, limit.offset_val)) {
    uncompressed = &child;
  }
  // propagate statistics in the child node
  auto child_stats = PropagateStatistics(limit.children[0]);
  // return the node stats, with as expected cardinality the amount specified in
  // the limit
  if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
    auto constant_limit = limit.limit_val.GetConstantValue();
    if (limit.offset_val.Type() == LimitNodeType::UNSET && child_stats &&
        child_stats->has_max_cardinality &&
        child_stats->max_cardinality < constant_limit) {
      DropGroupLimit(*limit.children[0]);
      node_ptr = std::move(limit.children[0]);
      return child_stats;
    }
    return std::make_unique<NodeStatistics>(constant_limit, constant_limit);
  }
  return nullptr;
}

}  // namespace duckdb
