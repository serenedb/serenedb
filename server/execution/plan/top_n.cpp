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

#include "server/execution/order/top_n.hpp"

#include "iresearch/types/operator/add.hpp"
#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/aggregate/perfect_hash_aggregate.hpp"
#include "server/execution/aggregate/state_spilling.hpp"
#include "server/execution/aggregate/top_groups.hpp"
#include "server/execution/join/join.hpp"
#include "server/execution/order/order.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/top_n.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

static bool MayOutgrowMemory(const TupleDataLayout& layout, const idx_t limit) {
  return layout.HasDestructor() ||
         AggregateStateSpilling::TryCreateSpillPlan(layout) ||
         (limit > STANDARD_VECTOR_SIZE && !layout.AllConstant());
}

static void LimitPerfectHash(PhysicalPerfectHashAggregate& aggregate,
                             PhysicalOperator& plan, const idx_t limit,
                             const BoundOrderByNode& order) {
  if (order.expression->GetExpressionType() != ExpressionType::BOUND_REF) {
    return;
  }
  const auto source = PhysicalHashAggregate::AggregateColumn(
    plan, downCast<BoundReferenceExpression>(*order.expression).Index());
  if (source.column.IsValid() && !source.recoded) {
    aggregate.LimitGroups(limit, source.column.GetIndex(),
                          OrderModifiers(order.type, order.null_order));
  }
}

static bool TryLimitGroups(ClientContext& context, PhysicalOperator& plan,
                           const LogicalTopN& op, const bool runs_once) {
  idx_t limit;
  if (!TryAddOperator::Operation(op.limit, op.offset, limit) || limit == 0) {
    return false;
  }
  if (auto& input = PhysicalProjection::InputOf(plan);
      input.type == PhysicalOperatorType::PERFECT_HASH_GROUP_BY) {
    LimitPerfectHash(downCast<PhysicalPerfectHashAggregate>(input), plan, limit,
                     op.orders[0]);
    return false;
  }
  auto aggregate = PhysicalHashAggregate::GetLimitable(plan);
  if (!aggregate) {
    return false;
  }
  auto& data = aggregate->grouped_aggregate_data;
  GroupLimit group_limit;
  group_limit.limit = limit;
  group_limit.keys_in_order = data.group_limit.keys_in_order;
  group_limit.needs_order = true;
  for (auto& order : op.orders) {
    if (order.expression->GetExpressionType() != ExpressionType::BOUND_REF) {
      return false;
    }
    const auto source = PhysicalHashAggregate::AggregateColumn(
      plan, downCast<BoundReferenceExpression>(*order.expression).Index());
    if (!source.column.IsValid()) {
      return false;
    }
    group_limit.AddColumn(source.column.GetIndex(), order.type,
                          order.null_order);
  }
  const auto filters_scan =
    data.group_limit.FilterColumn() == group_limit.columns[0];
  if (group_limit.LeadsByGroup(data.groups.size()) && !filters_scan &&
      !GroupedAggregateData::TopCutsGroups(context, limit,
                                           aggregate->estimated_cardinality,
                                           group_limit.keys_in_order)) {
    return false;
  }
  if (filters_scan) {
    group_limit.filter = std::move(data.group_limit.filter);
    group_limit.filter_column = group_limit.columns[0];
  }
  data.group_limit = std::move(group_limit);
  if (runs_once && limit <= STANDARD_VECTOR_SIZE) {
    aggregate->top_groups = irs::TopGroups::TryCreate(
      data, aggregate->children[0],
      aggregate->groupings[0].Table().GetLayout().GetRowWidth());
  }
  const auto orders_all_groups =
    data.group_limit.columns.size() == data.groups.size();
  if (data.group_limit.RanksByAggregate(data.groups.size()) ||
      (!orders_all_groups &&
       MayOutgrowMemory(aggregate->groupings[0].Table().GetLayout(), limit))) {
    return false;
  }
  return aggregate->TryFuseTopN(context, op.offset) &&
         aggregate->groupings[0].ReturnsSortedGroups();
}

static std::vector<idx_t> RebaseColumns(
  std::span<const ProjectionIndex> columns, LogicalOperator& from,
  const LogicalOperator& to) {
  std::vector<idx_t> result;
  if (columns.empty()) {
    result = irs::Indexes<idx_t>(from.types.size());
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
  std::span<const ProjectionIndex> projection_map, const BoundLimitNode& limit,
  const BoundLimitNode& offset) {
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
  if (TryLimitGroups(context, plan, op, planning_recursive_cte_depth == 0)) {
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
  auto& top_n =
    op.limit + op.offset > STANDARD_VECTOR_SIZE
      ? Make<PhysicalOrder>(
          context, plan.GetTypes(), op.types, std::move(op.orders),
          std::move(projections),
          SortTop{op.offset, op.limit, std::move(op.dynamic_filter),
                  op.KeepsFewRows(context)},
          op.estimated_cardinality)
      : Make<PhysicalTopN>(op.types, std::move(op.orders), op.limit, op.offset,
                           std::move(op.dynamic_filter),
                           op.estimated_cardinality, std::move(projections));
  top_n.children.push_back(plan);
  return top_n;
}

}  // namespace duckdb
