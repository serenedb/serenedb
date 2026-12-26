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
#include "iresearch/common/sorting/ordered_words.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "iresearch/execution/operator/helper/physical_limit.hpp"
#include "iresearch/execution/operator/helper/physical_limit_percent.hpp"
#include "iresearch/execution/operator/helper/physical_streaming_limit.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static optional_ptr<PhysicalTableScan> FindUnfilteredScan(
  PhysicalOperator& plan) {
  auto& child = PhysicalProjection::InputOf(plan);
  if (child.type != PhysicalOperatorType::TABLE_SCAN) {
    return nullptr;
  }
  auto& scan = downCast<PhysicalTableScan>(child);
  if (scan.table_filters && scan.table_filters->HasFilters()) {
    return nullptr;
  }
  return scan;
}

bool UseBatchLimit(PhysicalOperator& child_node, BoundLimitNode& limit_val,
                   BoundLimitNode& offset_val) {
#ifdef DUCKDB_ALTERNATIVE_VERIFY
  return true;
#else
  // we only want to use the batch limit when we are executing a complex query
  // (e.g. involving a filter or join) if we are doing a limit over a table scan
  // we are otherwise scanning a lot of rows just to throw them away
  if (FindUnfilteredScan(child_node)) {
    return false;
  }
  // we only use batch limit when we are computing a small amount of values
  // as the batch limit materializes this many rows PER thread
  static constexpr const idx_t BATCH_LIMIT_THRESHOLD = 10000;

  if (limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
    return false;
  }
  if (offset_val.Type() == LimitNodeType::EXPRESSION_VALUE) {
    return false;
  }
  idx_t total_offset = limit_val.GetConstantValue();
  if (offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
    total_offset += offset_val.GetConstantValue();
  }
  return total_offset <= BATCH_LIMIT_THRESHOLD;
#endif
}

static optional_idx GetLimit(BoundLimitNode& limit_val,
                             BoundLimitNode& offset_val) {
  if (limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
    return optional_idx();
  }
  if (offset_val.Type() != LimitNodeType::CONSTANT_VALUE &&
      offset_val.Type() != LimitNodeType::UNSET) {
    return optional_idx();
  }

  idx_t total = limit_val.GetConstantValue();
  if (offset_val.Type() == LimitNodeType::CONSTANT_VALUE &&
      !TryAddOperator::Operation(total, offset_val.GetConstantValue(), total)) {
    return optional_idx();
  }
  return optional_idx(total);
}

static void BoundByKeys(GroupedAggregateData& data) {
  auto& group_limit = data.group_limit;
  for (idx_t group = 0; group < data.groups.size(); group++) {
    if (!irs::IsEncodedKey(data.groups[group]->GetReturnType())) {
      group_limit.AddColumn(group, OrderType::ASCENDING,
                            OrderByNullType::NULLS_LAST);
    }
  }
  group_limit.by_hash = group_limit.columns.empty();
}

static void TrySetGroupLimit(ClientContext& context, PhysicalOperator& plan,
                             idx_t limit) {
  if (auto& child = PhysicalProjection::InputOf(plan);
      child.type == PhysicalOperatorType::PERFECT_HASH_GROUP_BY) {
    downCast<PhysicalPerfectHashAggregate>(child).LimitGroups(limit);
    return;
  }
  auto aggregate = PhysicalHashAggregate::GetLimitable(plan);
  if (!aggregate) {
    return;
  }
  auto& data = aggregate->grouped_aggregate_data;
  auto& group_limit = data.group_limit;
  const auto has_aggregates = !data.aggregates.empty();
  if (group_limit.stays_above ||
      (!group_limit.limit.IsValid() &&
       !GroupedAggregateData::LimitCutsGroups(
         context, limit, aggregate->estimated_cardinality))) {
    return;
  }
  group_limit.limit = limit;
  if (limit == 0 || !has_aggregates) {
    return;
  }
  if (!group_limit.filter) {
    BoundByKeys(data);
  }
  aggregate->TryFuseTopN(context, 0);
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalLimit& op) {
  D_ASSERT(op.children.size() == 1);
  if (op.children[0]->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
    auto& order = downCast<LogicalOrder>(*op.children[0]);
    if (auto consumed =
          TryConsumeTopN(*order.children[0], order.orders.size(),
                         order.projection_map, op.limit_val, op.offset_val)) {
      return *consumed;
    }
  }
  auto& plan = CreatePlan(*op.children[0]);
  auto total_limit = GetLimit(op.limit_val, op.offset_val);
  if (op.offset_val.Type() != LimitNodeType::UNSET &&
      !PreserveInsertionOrder(plan)) {
    context.WarnUser(
      "OFFSET is applied to a query whose row order is not guaranteed - the "
      "result may "
      "differ between runs. This happens when the query contains "
      "order-breaking operators (e.g. "
      "hash joins or aggregations), reads from a source that does not preserve "
      "order, or when "
      "preserve_insertion_order=false. Add an ORDER BY to make the result "
      "deterministic.");
  }
  if (total_limit.IsValid()) {
    if (auto scan = FindUnfilteredScan(plan)) {
      scan->row_limit = total_limit;
    }
    TrySetGroupLimit(context, plan, total_limit.GetIndex());
  }

  switch (op.limit_val.Type()) {
    case LimitNodeType::EXPRESSION_PERCENTAGE:
    case LimitNodeType::CONSTANT_PERCENTAGE: {
      auto& limit = Make<PhysicalLimitPercent>(
        op.types, std::move(op.limit_val), std::move(op.offset_val),
        op.estimated_cardinality);
      limit.children.push_back(plan);
      return limit;
    }
    default: {
      if (!PreserveInsertionOrder(plan)) {
        // use parallel streaming limit if insertion order is not important
        auto& limit = Make<PhysicalStreamingLimit>(
          op.types, std::move(op.limit_val), std::move(op.offset_val),
          op.estimated_cardinality, true);
        limit.children.push_back(plan);
        return limit;
      }

      // maintaining insertion order is important
      if (UseBatchIndex(plan) &&
          UseBatchLimit(plan, op.limit_val, op.offset_val)) {
        // source supports batch index: use parallel batch limit
        auto& limit = Make<PhysicalLimit>(op.types, std::move(op.limit_val),
                                          std::move(op.offset_val),
                                          op.estimated_cardinality);
        limit.children.push_back(plan);
        return limit;
      }

      // source does not support batch index: use a non-parallel streaming limit
      auto& limit = Make<PhysicalStreamingLimit>(
        op.types, std::move(op.limit_val), std::move(op.offset_val),
        op.estimated_cardinality, false);
      limit.children.push_back(plan);
      return limit;
    }
  }
}

}  // namespace duckdb
