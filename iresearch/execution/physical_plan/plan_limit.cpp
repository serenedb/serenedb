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

#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/aggregate/physical_limited_distinct.hpp"
#include "iresearch/execution/operator/aggregate/physical_partitioned_aggregate.hpp"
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
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static optional_ptr<PhysicalTableScan> FindUnfilteredScan(
  PhysicalOperator& plan) {
  std::reference_wrapper<PhysicalOperator> current = plan;
  while (current.get().type == PhysicalOperatorType::PROJECTION) {
    current = current.get().children[0];
  }
  if (current.get().type != PhysicalOperatorType::TABLE_SCAN) {
    return nullptr;
  }
  auto& scan = downCast<PhysicalTableScan>(current.get());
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

static bool CanUseLimitedDistinct(const PhysicalHashAggregate& hash_aggregate) {
  if (hash_aggregate.grouped_aggregate_data.groups.empty()) {
    return false;
  }
  if (hash_aggregate.grouping_sets.size() != 1) {
    return false;
  }
  if (!hash_aggregate.grouped_aggregate_data.GetGroupingFunctions().empty()) {
    return false;
  }
  if (!hash_aggregate.grouped_aggregate_data.aggregates.empty()) {
    return false;
  }
  if (hash_aggregate.groupings[0].ReturnsTopGroups()) {
    return false;
  }
  return true;
}

static void TrySetGroupLimit(ClientContext& context, PhysicalOperator& plan,
                             idx_t limit) {
  auto aggregate = PhysicalHashAggregate::GetLimitable(plan);
  if (!aggregate) {
    return;
  }
  auto& data = aggregate->grouped_aggregate_data;
  if (!data.group_limit.limit.IsValid() &&
      !GroupedAggregateData::LimitCutsGroups(
        context, limit, aggregate->estimated_cardinality)) {
    return;
  }
  data.group_limit.limit = limit;
  if (limit != 0 && GroupedAggregateData::SortKeysMatchValues(data.groups)) {
    aggregate->FuseTopN(0);
  }
}

static PhysicalOperator& CreateLimitedDistinct(
  PhysicalPlanGenerator& generator, PhysicalOperator& aggregate,
  std::vector<std::unique_ptr<Expression>>& groups, idx_t limit) {
  D_ASSERT(aggregate.children.size() == 1);
  auto& limited = generator.Make<PhysicalLimitedDistinct>(
    aggregate.types, std::move(groups), limit, aggregate.estimated_cardinality);
  limited.children.push_back(aggregate.children[0]);
  return limited;
}

static bool HasFewerGroups(const PhysicalOperator& aggregate, idx_t limit) {
  return aggregate.estimated_cardinality <= limit / 2 &&
         aggregate.children[0].get().estimated_cardinality >=
           STANDARD_VECTOR_SIZE;
}

static PhysicalOperator* TryLimitGroups(PhysicalPlanGenerator& generator,
                                        PhysicalOperator& plan, idx_t limit) {
  switch (plan.type) {
    case PhysicalOperatorType::HASH_GROUP_BY: {
      auto& aggregate = downCast<PhysicalHashAggregate>(plan);
      if (!CanUseLimitedDistinct(aggregate)) {
        return nullptr;
      }
      return &CreateLimitedDistinct(
        generator, aggregate, aggregate.grouped_aggregate_data.groups, limit);
    }
    case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
      auto& aggregate = downCast<PhysicalPerfectHashAggregate>(plan);
      if (!aggregate.aggregates.empty() || aggregate.max_groups < limit) {
        return nullptr;
      }
      if (HasFewerGroups(aggregate, limit)) {
        aggregate.stop_after_groups = limit;
        return nullptr;
      }
      return &CreateLimitedDistinct(generator, aggregate, aggregate.groups,
                                    limit);
    }
    case PhysicalOperatorType::PARTITIONED_AGGREGATE: {
      auto& aggregate = downCast<PhysicalPartitionedAggregate>(plan);
      if (!aggregate.aggregates.empty() || HasFewerGroups(aggregate, limit)) {
        return nullptr;
      }
      return &CreateLimitedDistinct(generator, aggregate, aggregate.groups,
                                    limit);
    }
    default:
      return nullptr;
  }
}

static PhysicalOperator* TryCreateLimitedDistinct(
  PhysicalPlanGenerator& generator, PhysicalOperator& plan, idx_t limit) {
  if (plan.type != PhysicalOperatorType::PROJECTION) {
    return TryLimitGroups(generator, plan, limit);
  }
  auto& projection = downCast<PhysicalProjection>(plan);
  D_ASSERT(projection.children.size() == 1);
  auto limited = TryLimitGroups(generator, projection.children[0].get(), limit);
  if (!limited) {
    return nullptr;
  }
  auto& new_projection = generator.Make<PhysicalProjection>(
    projection.types, std::move(projection.select_list),
    projection.estimated_cardinality);
  new_projection.children.push_back(*limited);
  return &new_projection;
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
  auto* limit_child = &plan;
  auto total_limit = op.TotalRows();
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
    // Create the child plan first, then rewrite safe GROUP BY aggregates into
    // LIMITED_DISTINCT. The LIMIT node still stays on top to enforce the actual
    // LIMIT/OFFSET semantics.
    auto* limited_plan =
      total_limit.GetIndex() <=
          GroupedAggregateData::MAXIMUM_UNPARTITIONED_GROUPS
        ? TryCreateLimitedDistinct(*this, plan, total_limit.GetIndex())
        : nullptr;
    if (limited_plan) {
      limit_child = limited_plan;
    } else {
      TrySetGroupLimit(context, plan, total_limit.GetIndex());
    }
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
      if (!PreserveInsertionOrder(*limit_child)) {
        // use parallel streaming limit if insertion order is not important
        auto& limit = Make<PhysicalStreamingLimit>(
          op.types, std::move(op.limit_val), std::move(op.offset_val),
          op.estimated_cardinality, true);
        limit.children.push_back(*limit_child);
        return limit;
      }

      // maintaining insertion order is important
      if (UseBatchIndex(*limit_child) &&
          UseBatchLimit(*limit_child, op.limit_val, op.offset_val)) {
        // source supports batch index: use parallel batch limit
        auto& limit = Make<PhysicalLimit>(op.types, std::move(op.limit_val),
                                          std::move(op.offset_val),
                                          op.estimated_cardinality);
        limit.children.push_back(*limit_child);
        return limit;
      }

      // source does not support batch index: use a non-parallel streaming limit
      auto& limit = Make<PhysicalStreamingLimit>(
        op.types, std::move(op.limit_val), std::move(op.offset_val),
        op.estimated_cardinality, false);
      limit.children.push_back(*limit_child);
      return limit;
    }
  }
}

}  // namespace duckdb
