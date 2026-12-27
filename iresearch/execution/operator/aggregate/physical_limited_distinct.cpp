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

#include "iresearch/execution/operator/aggregate/physical_limited_distinct.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pairwise_merge.hpp"

namespace duckdb {

static std::vector<LogicalType> GetPayloadTypes(
  const std::vector<std::unique_ptr<Expression>>& aggregates) {
  std::vector<LogicalType> payload_types;
  for (auto& aggr_expr : aggregates) {
    auto& aggr = downCast<BoundAggregateExpression>(*aggr_expr);
    for (auto& child : aggr.GetChildren()) {
      payload_types.push_back(child->GetReturnType());
    }
  }
  return payload_types;
}

static std::vector<AggregateObject> GetAggregateObjects(
  const std::vector<std::unique_ptr<Expression>>& aggregates) {
  std::vector<BoundAggregateExpression*> aggregate_ptrs;
  for (auto& aggr : aggregates) {
    aggregate_ptrs.push_back(&downCast<BoundAggregateExpression>(*aggr));
  }
  return AggregateObject::CreateAggregateObjects(aggregate_ptrs);
}

PhysicalLimitedDistinct::PhysicalLimitedDistinct(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> groups_p,
  std::vector<std::unique_ptr<Expression>> aggregates_p, idx_t limit_p,
  idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::LIMITED_DISTINCT,
                     std::move(types), estimated_cardinality),
    groups(std::move(groups_p)),
    aggregates(std::move(aggregates_p)),
    limit(limit_p) {
  for (auto& group : groups) {
    group_types.push_back(group->GetReturnType());
  }
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
struct LimitedDistinctGlobalSinkState : public GlobalSinkState {
  idx_t Count() const { return ht ? ht->Count() : 0; }

  std::atomic<bool> limit_reached = false;
  irs::PairwiseMerge<std::unique_ptr<GroupedAggregateHashTable>> merge;
  std::unique_ptr<GroupedAggregateHashTable> ht;
};

struct LimitedDistinctLocalSinkState : public LocalSinkState {
  LimitedDistinctLocalSinkState(const PhysicalLimitedDistinct& op,
                                ExecutionContext& context)
    : group_executor(context.client, op.groups),
      payload_executor(context.client) {
    auto& allocator = Allocator::Get(context.client);

    auto aggregate_objects = GetAggregateObjects(op.aggregates);
    auto payload_types = GetPayloadTypes(op.aggregates);

    ht = std::make_unique<GroupedAggregateHashTable>(
      context.client, allocator, op.group_types, payload_types,
      aggregate_objects);

    group_chunk.Initialize(allocator, op.group_types);

    // Build payload executor for aggregate children
    for (auto& aggr_expr : op.aggregates) {
      auto& aggr = downCast<BoundAggregateExpression>(*aggr_expr);
      for (auto& child : aggr.GetChildren()) {
        payload_executor.AddExpression(*child);
      }
    }

    if (!payload_types.empty()) {
      payload_chunk.Initialize(allocator, payload_types);
    }
  }

  std::unique_ptr<GroupedAggregateHashTable> ht;
  ExpressionExecutor group_executor;
  ExpressionExecutor payload_executor;
  DataChunk group_chunk;
  DataChunk payload_chunk;
};

std::unique_ptr<GlobalSinkState> PhysicalLimitedDistinct::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<LimitedDistinctGlobalSinkState>();
}

std::unique_ptr<LocalSinkState> PhysicalLimitedDistinct::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<LimitedDistinctLocalSinkState>(*this, context);
}

SinkResultType PhysicalLimitedDistinct::Sink(ExecutionContext& context,
                                             DataChunk& chunk,
                                             OperatorSinkInput& input) const {
  auto& gstate = downCast<LimitedDistinctGlobalSinkState>(input.global_state);
  auto& lstate = downCast<LimitedDistinctLocalSinkState>(input.local_state);

  if (limit == 0) {
    return SinkResultType::FINISHED;
  }

  if (gstate.limit_reached) {
    return SinkResultType::FINISHED;
  }

  // Execute group expressions
  lstate.group_chunk.Reset();
  lstate.group_executor.Execute(chunk, lstate.group_chunk);

  // Execute payload expressions (aggregate children)
  if (lstate.payload_chunk.ColumnCount() > 0) {
    lstate.payload_chunk.Reset();
    lstate.payload_executor.Execute(chunk, lstate.payload_chunk);
    std::vector<idx_t> filter;
    lstate.ht->AddChunk(lstate.group_chunk, lstate.payload_chunk, filter);
  } else {
    // No aggregates - just track groups
    DataChunk empty_payload;
    std::vector<idx_t> filter;
    lstate.ht->AddChunk(lstate.group_chunk, empty_payload, filter);
  }

  // Check if we have enough groups for early termination
  if (limit > 0 && lstate.ht->Count() >= limit) {
    if (!gstate.limit_reached.exchange(true)) {
      gstate.ht = std::move(lstate.ht);
    }
    return SinkResultType::FINISHED;
  }

  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalLimitedDistinct::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate = downCast<LimitedDistinctGlobalSinkState>(input.global_state);
  auto& lstate = downCast<LimitedDistinctLocalSinkState>(input.local_state);

  if (gstate.limit_reached || lstate.ht->Count() == 0) {
    return SinkCombineResultType::FINISHED;
  }
  gstate.merge.Add(std::move(lstate.ht), [&](auto& own, auto& waiting) {
    if (own->Count() >= limit) {
      return;
    }
    std::swap(own, waiting);
    if (own->Count() < limit) {
      own->Combine(*waiting);
    }
  });
  return SinkCombineResultType::FINISHED;
}

SinkFinalizeType PhysicalLimitedDistinct::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<LimitedDistinctGlobalSinkState>(input.global_state);
  if (!gstate.ht) {
    gstate.ht = gstate.merge.Take();
  }
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
struct LimitedDistinctGlobalSourceState : public GlobalSourceState {
  LimitedDistinctGlobalSourceState(const PhysicalLimitedDistinct& op,
                                   ClientContext& context)
    : initialized(false),
      total_rows(
        downCast<LimitedDistinctGlobalSinkState>(*op.sink_state).Count()),
      rows_scanned(0) {
    group_chunk.Initialize(Allocator::Get(context), op.group_types);

    std::vector<LogicalType> payload_types;
    for (auto& aggr_expr : op.aggregates) {
      auto& aggr = downCast<BoundAggregateExpression>(*aggr_expr);
      payload_types.push_back(aggr.GetReturnType());
    }
    if (!payload_types.empty()) {
      payload_chunk.Initialize(Allocator::Get(context), payload_types);
    }
  }

  AggregateHTScanState scan_state;
  bool initialized;
  const idx_t total_rows;
  std::atomic<idx_t> rows_scanned;
  DataChunk group_chunk;
  DataChunk payload_chunk;
};

std::unique_ptr<GlobalSourceState>
PhysicalLimitedDistinct::GetGlobalSourceState(ClientContext& context) const {
  return std::make_unique<LimitedDistinctGlobalSourceState>(*this, context);
}

ProgressData PhysicalLimitedDistinct::GetProgress(
  ClientContext& context, GlobalSourceState& gstate) const {
  auto& state = downCast<LimitedDistinctGlobalSourceState>(gstate);
  ProgressData progress;
  progress.total = double(std::max<idx_t>(state.total_rows, 1));
  progress.done =
    state.total_rows == 0
      ? 1.0
      : double(state.rows_scanned.load(std::memory_order_relaxed));
  return progress;
}

void PhysicalLimitedDistinct::SourceFinished(ClientContext& context,
                                             GlobalSourceState& gstate) const {
  auto& state = downCast<LimitedDistinctGlobalSourceState>(gstate);
  state.rows_scanned.store(state.total_rows, std::memory_order_relaxed);
}

std::unique_ptr<LocalSourceState> PhysicalLimitedDistinct::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  return std::make_unique<LocalSourceState>();
}

SourceResultType PhysicalLimitedDistinct::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& gstate_sink = downCast<LimitedDistinctGlobalSinkState>(*sink_state);
  auto& gstate_source =
    downCast<LimitedDistinctGlobalSourceState>(input.global_state);

  if (!gstate_sink.ht) {
    return SourceResultType::FINISHED;
  }
  if (!gstate_source.initialized) {
    gstate_sink.ht->InitializeScan(gstate_source.scan_state);
    gstate_source.initialized = true;
  }

  while (true) {
    gstate_source.group_chunk.Reset();
    gstate_source.payload_chunk.Reset();

    if (!gstate_sink.ht->Scan(gstate_source.scan_state,
                              gstate_source.group_chunk,
                              gstate_source.payload_chunk)) {
      return SourceResultType::FINISHED;
    }
    // Aggregate hash table scan returns "has more" when advancing between
    // partitions, even if the current output chunk is empty. Keep scanning
    // until we either see rows or exhaust the partitions.
    if (gstate_source.group_chunk.size() > 0) {
      break;
    }
  }

  // Copy results into output chunk (groups + aggregate results)
  idx_t col = 0;
  for (idx_t i = 0; i < gstate_source.group_chunk.ColumnCount(); i++) {
    chunk.data[col].Reference(gstate_source.group_chunk.data[i]);
    col++;
  }
  for (idx_t i = 0; i < gstate_source.payload_chunk.ColumnCount(); i++) {
    chunk.data[col].Reference(gstate_source.payload_chunk.data[i]);
    col++;
  }

  gstate_source.rows_scanned.fetch_add(chunk.size(), std::memory_order_relaxed);
  return chunk.size() == 0 ? SourceResultType::FINISHED
                           : SourceResultType::HAVE_MORE_OUTPUT;
}

InsertionOrderPreservingMap<std::string>
PhysicalLimitedDistinct::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["Groups"] = absl::StrJoin(groups, "\n", ExpressionNameFormatter());
  result["Limit"] = absl::StrCat(limit);
  return result;
}

}  // namespace duckdb
