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

#include "iresearch/common/sorting/sort_strategy.hpp"

#include <absl/algorithm/container.h>

#include <utility>

#include "iresearch/common/sorting/clustered_sort.hpp"
#include "iresearch/common/sorting/full_sort.hpp"
#include "iresearch/common/sorting/hashed_sort.hpp"
#include "iresearch/common/sorting/natural_sort.hpp"
#include "iresearch/common/sorting/partitioned_sort.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace duckdb {

SortPayload::SortPayload(
  ClientContext& client, const std::vector<LogicalType>& types,
  const std::vector<std::unique_ptr<Expression>>& sort_exprs)
  : executor(client) {
  std::vector<LogicalType> sort_types;
  sort_types.reserve(sort_exprs.size());
  for (const auto& expr : sort_exprs) {
    sort_types.push_back(expr->GetReturnType());
    executor.AddExpression(*expr);
  }
  computed.Initialize(client, sort_types);
  rows.InitializeEmpty(types);
}

DataChunk& SortPayload::Compute(DataChunk& input) {
  rows.Reset();
  for (idx_t i = 0; i < input.ColumnCount(); ++i) {
    rows.data[i].Reference(input.data[i]);
  }
  if (computed.ColumnCount()) {
    computed.Reset();
    executor.Execute(input, computed);
    for (idx_t i = 0; i < computed.ColumnCount(); ++i) {
      rows.data[input.ColumnCount() + i].Reference(computed.data[i]);
    }
  }
  rows.SetChildCardinality(input.size());
  return rows;
}

//===--------------------------------------------------------------------===//
// SortStrategy
//===--------------------------------------------------------------------===//
SortStrategy::SortStrategy(const Types& input_types)
  : payload_types(input_types) {
  // The payload prefix is the same as the input schema
  for (column_t i = 0; i < payload_types.size(); ++i) {
    scan_ids.emplace_back(i);
  }
}

SortStrategy::Types SortStrategy::KeyTypes(
  const std::span<const BoundOrderByNode> orders) {
  Types types;
  types.reserve(orders.size());
  for (const auto& order : orders) {
    types.push_back(order.expression->GetReturnType());
  }
  return types;
}

std::vector<OrderModifiers> SortStrategy::KeyModifiers(
  const std::span<const BoundOrderByNode> orders) {
  std::vector<OrderModifiers> modifiers;
  modifiers.reserve(orders.size());
  for (const auto& order : orders) {
    modifiers.emplace_back(order.type, order.null_order);
  }
  return modifiers;
}

void SortStrategy::Synchronize(ClientContext& client,
                               const GlobalSinkState& source,
                               GlobalSinkState& target) const {}

void SortStrategy::SortColumnData(ExecutionContext& context, hash_t hash_bin,
                                  OperatorSinkFinalizeInput& finalize) const {
  // Nothing to sort
  return;
}

void SortStrategy::MaterializeColumnData(ExecutionContext&, idx_t,
                                         OperatorSourceInput&) const {}

SortStrategy::SortedGroup SortStrategy::GetSortedGroup(idx_t,
                                                       GlobalSinkState&) const {
  SDB_UNREACHABLE();
}

void SortStrategy::AddSortColumns(std::vector<BoundOrderByNode>& orders) {
  // We have to compute ordering expressions ourselves and materialise them.
  // To do this, we scan the orders and add generate extra payload columns that
  // we can reference.
  sort_ids.reserve(orders.size());
  for (auto& order : orders) {
    if (order.expression->GetExpressionClass() == ExpressionClass::BOUND_REF) {
      sort_ids.push_back(
        downCast<BoundReferenceExpression>(*order.expression).Index());
      continue;
    }
    const auto type = order.expression->GetReturnType();
    const auto column = payload_types.size();
    sort_exprs.push_back(
      std::exchange(order.expression,
                    std::make_unique<BoundReferenceExpression>(type, column)));
    sort_ids.push_back(column);
    payload_types.push_back(type);
  }
}

std::unique_ptr<Sort> SortStrategy::CreateSort(
  ClientContext& client, const std::vector<BoundOrderByNode>& orders) const {
  std::vector<idx_t> projection_map(payload_types.size());
  absl::c_iota(projection_map, 0);
  return std::make_unique<Sort>(client, orders, payload_types, projection_map);
}

std::vector<idx_t> SortStrategy::GetPartitionBegins(
  idx_t hash_bin, OperatorSourceInput& source) const {
  return {};
}

std::unique_ptr<LocalSourceState> SortStrategy::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  return std::make_unique<LocalSourceState>();
}

std::unique_ptr<SortStrategy> SortStrategy::Factory(
  ClientContext& client,
  const std::vector<std::unique_ptr<Expression>>& partition_bys,
  const std::vector<BoundOrderByNode>& order_bys, const Types& payload_types,
  const std::vector<std::unique_ptr<BaseStatistics>>& partitions_stats,
  const OperatorPartitionInfo& partition_info, idx_t estimated_cardinality) {
  if (partition_info.RequiresPartitionColumns()) {
    return std::make_unique<PartitionedSort>(client, order_bys, payload_types,
                                             partition_info);
  }
  if (!partition_bys.empty()) {
    const bool group_partitions = false;
    return std::make_unique<HashedSort>(
      client, partition_bys, order_bys, payload_types, partitions_stats,
      estimated_cardinality, group_partitions);
  }
  if (!order_bys.empty()) {
    const bool may_be_ordered = false;
    return std::make_unique<FullSort>(client, order_bys, payload_types,
                                      may_be_ordered, 0, estimated_cardinality);
  }
  return std::make_unique<NaturalSort>(payload_types);
}

std::unique_ptr<SortStrategy> SortStrategy::ForWindow(
  ClientContext& client,
  const std::vector<std::unique_ptr<Expression>>& partition_bys,
  const std::vector<BoundOrderByNode>& order_bys, const Types& payload_types,
  const std::vector<std::unique_ptr<BaseStatistics>>& partitions_stats,
  const OperatorPartitionInfo& partition_info, idx_t estimated_cardinality) {
  const bool may_be_ordered = partition_info.RequiresBatchIndex() ||
                              TaskScheduler::QueryThreads(client) == 1;
  if (partition_info.RequiresPartitionColumns() ||
      (partition_bys.empty() && order_bys.empty())) {
    return Factory(client, partition_bys, order_bys, payload_types,
                   partitions_stats, partition_info, estimated_cardinality);
  }
  if (partition_bys.empty()) {
    return std::make_unique<FullSort>(client, order_bys, payload_types,
                                      may_be_ordered, 0, estimated_cardinality);
  }
  if (may_be_ordered) {
    return std::make_unique<ClusteredSort>(client, partition_bys, order_bys,
                                           payload_types, partitions_stats,
                                           estimated_cardinality);
  }
  const bool group_partitions = true;
  return std::make_unique<HashedSort>(client, partition_bys, order_bys,
                                      payload_types, partitions_stats,
                                      estimated_cardinality, group_partitions);
}

//===--------------------------------------------------------------------===//
// NextBatch
//===--------------------------------------------------------------------===//
SinkNextBatchType SortStrategy::NextBatch(
  ExecutionContext& context, OperatorSinkNextBatchInput& batch) const {
  return SinkNextBatchType::READY;
}

void SortStrategy::RegisterHyperLogLog(LocalSinkState&,
                                       ParallelHyperLogLogLocalState&) const {
  // NOP for all but HashedSort
}

}  // namespace duckdb
