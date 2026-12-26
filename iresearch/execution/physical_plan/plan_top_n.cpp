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

#include "iresearch/common/operator/add.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/join/physical_join.hpp"
#include "iresearch/execution/operator/order/physical_top_n.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_top_n.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool TryLimitGroups(PhysicalOperator& plan, const LogicalTopN& op) {
  auto aggregate = PhysicalHashAggregate::GetLimitable(plan);
  idx_t limit;
  if (!aggregate || !TryAddOperator::Operation(op.limit, op.offset, limit) ||
      limit == 0) {
    return false;
  }
  auto& data = aggregate->grouped_aggregate_data;
  if (!GroupedAggregateData::SortKeysMatchValues(data.groups)) {
    return false;
  }
  GroupLimit group_limit;
  group_limit.limit = limit;
  for (auto& order : op.orders) {
    if (order.expression->GetExpressionType() != ExpressionType::BOUND_REF) {
      return false;
    }
    const auto source = PhysicalHashAggregate::AggregateColumn(
      plan, downCast<BoundReferenceExpression>(*order.expression).Index());
    if (!source.column.IsValid() || !GroupedAggregateData::SortKeysMatchValues(
                                      order.expression->GetReturnType())) {
      return false;
    }
    group_limit.AddColumn(source.column.GetIndex(), order.type,
                          order.null_order);
  }
  if (data.group_limit.FilterColumn() == group_limit.columns[0]) {
    group_limit.filter = std::move(data.group_limit.filter);
    group_limit.filter_column = group_limit.columns[0];
  }
  data.group_limit = std::move(group_limit);
  if (data.group_limit.RanksByAggregate(data.groups.size()) ||
      data.group_limit.columns.size() != data.groups.size()) {
    return false;
  }
  aggregate->FuseTopN(op.offset);
  return true;
}

static std::vector<idx_t> RebaseColumns(
  const std::vector<ProjectionIndex>& columns, LogicalOperator& from,
  const LogicalOperator& to) {
  std::vector<idx_t> result;
  if (columns.empty()) {
    for (idx_t i = 0; i < from.types.size(); i++) {
      result.push_back(i);
    }
  } else {
    for (auto& idx : columns) {
      result.push_back(idx.GetIndex());
    }
  }
  for (std::reference_wrapper<LogicalOperator> node = from; &node.get() != &to;
       node = *node.get().children[0]) {
    auto& expressions = node.get().expressions;
    for (auto& i : result) {
      i = downCast<BoundReferenceExpression>(*expressions[i]).Index();
    }
  }
  return result;
}

optional_ptr<PhysicalOperator> PhysicalPlanGenerator::TryConsumeTopN(
  LogicalOperator& child, idx_t order_count,
  const std::vector<ProjectionIndex>& projection_map,
  const BoundLimitNode& limit, const BoundLimitNode& offset) {
  auto consumer = LogicalGet::TopNConsumer(child, order_count, limit, offset);
  if (!consumer || !consumer->function.consume_top_n(
                     context, *consumer->bind_data, limit, offset)) {
    return nullptr;
  }
  auto& get = *consumer;
  auto columns = RebaseColumns(projection_map, child, get);
  std::vector<ProjectionIndex> narrowed;
  narrowed.reserve(columns.size());
  for (auto column : columns) {
    narrowed.push_back(get.projection_ids.empty() ? ProjectionIndex(column)
                                                  : get.projection_ids[column]);
  }
  get.projection_ids = std::move(narrowed);
  get.ResolveOperatorTypes();
  return &CreatePlan(get);
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalTopN& op) {
  D_ASSERT(op.children.size() == 1);
  if (auto consumed = TryConsumeTopN(
        *op.children[0], op.orders.size(), op.projection_map,
        BoundLimitNode::ConstantValue(NumericCast<int64_t>(op.limit)),
        BoundLimitNode::ConstantValue(NumericCast<int64_t>(op.offset)))) {
    return *consumed;
  }
  auto& plan = CreatePlan(*op.children[0]);
  auto projections = PhysicalJoin::FillProjectionMap(plan, op.projection_map);
  if (TryLimitGroups(plan, op)) {
    if (op.projection_map.empty()) {
      return plan;
    }
    std::vector<std::unique_ptr<Expression>> select_list;
    for (auto column : projections) {
      select_list.push_back(std::make_unique<BoundReferenceExpression>(
        plan.GetTypes()[column], column));
    }
    auto& projection = Make<PhysicalProjection>(
      op.types, std::move(select_list), op.estimated_cardinality);
    projection.children.push_back(plan);
    return projection;
  }
  auto& top_n = Make<PhysicalTopN>(
    op.types, std::move(op.orders), NumericCast<idx_t>(op.limit),
    NumericCast<idx_t>(op.offset), std::move(op.dynamic_filter),
    op.estimated_cardinality, std::move(projections));
  top_n.children.push_back(plan);
  return top_n;
}

}  // namespace duckdb
