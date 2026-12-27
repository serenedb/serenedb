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

#include "iresearch/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <cmath>
#include <optional>
#include <span>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/execution/perfect_aggregate_hashtable.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pairwise_merge.hpp"
#include "iresearch/utils/weighted_part.hpp"

namespace duckdb {

PhysicalPerfectHashAggregate::PhysicalPerfectHashAggregate(
  PhysicalPlan& physical_plan, ClientContext& context,
  std::vector<LogicalType> types_p,
  std::vector<std::unique_ptr<Expression>> aggregates_p,
  std::vector<std::unique_ptr<Expression>> groups_p,
  const std::vector<std::unique_ptr<BaseStatistics>>& group_stats,
  std::vector<idx_t> required_bits_p, GroupLimit group_limit_p,
  idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::PERFECT_HASH_GROUP_BY,
                     std::move(types_p), estimated_cardinality),
    groups(std::move(groups_p)),
    aggregates(std::move(aggregates_p)),
    group_limit(std::move(group_limit_p)),
    required_bits(std::move(required_bits_p)) {
  group_limit.limit = optional_idx();
  D_ASSERT(groups.size() == group_stats.size());
  group_minima.reserve(group_stats.size());
  for (auto& stats : group_stats) {
    D_ASSERT(stats);
    auto& nstats = *stats;
    D_ASSERT(NumericStats::HasMin(nstats));
    group_minima.push_back(NumericStats::Min(nstats));
  }
  for (auto& expr : groups) {
    group_types.push_back(expr->GetReturnType());
  }

  std::vector<BoundAggregateExpression*> bindings;
  std::vector<LogicalType> payload_types_filters;
  for (auto& expr : aggregates) {
    D_ASSERT(expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE);
    D_ASSERT(expr->IsAggregate());
    auto& aggr = downCast<BoundAggregateExpression>(*expr);
    bindings.push_back(&aggr);

    D_ASSERT(!aggr.IsDistinct());
    D_ASSERT(aggr.Function().HasStateCombineCallback());
    for (auto& child : aggr.GetChildren()) {
      payload_types.push_back(child->GetReturnType());
    }
    if (aggr.GetFilter()) {
      payload_types_filters.push_back(aggr.GetFilter()->GetReturnType());
    }
  }
  for (const auto& pay_filters : payload_types_filters) {
    payload_types.push_back(pay_filters);
  }
  aggregate_objects = AggregateObject::CreateAggregateObjects(bindings);

  // filter_indexes must be pre-built, not lazily instantiated in parallel...
  idx_t aggregate_input_idx = 0;
  for (auto& aggregate : aggregates) {
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    aggregate_input_idx += aggr.GetChildren().size();
  }
  for (auto& aggregate : aggregates) {
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    if (aggr.GetFilter()) {
      auto& filter_ref = *aggr.GetFilter();
      auto& bound_ref_expr = downCast<BoundReferenceExpression>(filter_ref);
      auto it = filter_indexes.find(filter_ref);
      if (it == filter_indexes.end()) {
        filter_indexes[filter_ref] = bound_ref_expr.Index();
        bound_ref_expr.IndexMutable() = aggregate_input_idx++;
      } else {
        ++aggregate_input_idx;
      }
    }
  }
}

std::unique_ptr<PerfectAggregateHashTable>
PhysicalPerfectHashAggregate::CreateHT(Allocator& allocator,
                                       ClientContext& context) const {
  return std::make_unique<PerfectAggregateHashTable>(
    context, allocator, group_types, payload_types, aggregate_objects,
    group_minima, required_bits);
}

void PhysicalPerfectHashAggregate::LimitGroups(const idx_t limit) {
  if (aggregates.empty() && limit < Slots()) {
    group_limit = GroupLimit();
    group_limit.limit = limit;
  } else if (!group_limit.columns.empty()) {
    LimitGroups(limit, group_limit.columns[0], group_limit.order[0]);
  }
}

bool PhysicalPerfectHashAggregate::LimitSavesRows(const idx_t limit) const {
  static constexpr double ROWS_PER_FOUND_GROUP = 3;
  static constexpr double LEAST_SAVED_PART = 0.125;
  const auto rows = children[0].get().estimated_cardinality;
  const auto groups = std::min(estimated_cardinality, Slots());
  if (rows <= Slots() || limit >= groups) {
    return false;
  }
  const auto part = static_cast<double>(limit) / static_cast<double>(groups);
  const auto found = static_cast<double>(limit) * (1 - std::log(part));
  return ROWS_PER_FOUND_GROUP * found <=
         static_cast<double>(rows) * (1 - part - LEAST_SAVED_PART);
}

void PhysicalPerfectHashAggregate::LimitGroups(const idx_t limit,
                                               const idx_t column,
                                               const OrderModifiers order) {
  if (limit == 0 || group_limit.FilterColumn() != column ||
      !LimitSavesRows(limit)) {
    return;
  }
  group_limit.limit = limit;
  group_limit.columns = {column};
  group_limit.order = {order};
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class PerfectHashAggregateGlobalState : public GlobalSinkState {
 public:
  explicit PerfectHashAggregateGlobalState(
    const PhysicalPerfectHashAggregate& op) {
    const auto& group_limit = op.group_limit;
    const auto slots = idx_t(1)
                       << absl::c_accumulate(op.required_bits, idx_t(0));
    if (op.StopsAtLimit()) {
      most_groups = group_limit.limit.GetIndex();
      is_found = std::make_unique<std::atomic<bool>[]>(slots);
    } else if (group_limit.limit.IsValid()) {
      const auto column = group_limit.columns[0];
      const auto bits = std::span(op.required_bits).subspan(column);
      limit.emplace(slots, group_limit.limit.GetIndex(),
                    irs::SlotLimit::Key{
                      .shift = absl::c_accumulate(bits.subspan(1), idx_t(0)),
                      .bits = bits.front(),
                      .least = op.group_minima[column],
                      .order = group_limit.order[0]},
                    group_limit.filter);
    }
  }

  bool HasEnoughGroups() const {
    return is_found &&
           found_groups.load(std::memory_order_relaxed) >= most_groups;
  }
  void AddFound(const std::span<const sel_t> groups) {
    idx_t added = 0;
    for (const auto group : groups) {
      added += !is_found[group].exchange(true, std::memory_order_relaxed);
    }
    if (added != 0) {
      found_groups.fetch_add(added, std::memory_order_relaxed);
    }
  }

  irs::PairwiseMerge<irs::WeightedPart<PerfectAggregateHashTable>> merge;
  //! The lock for updating the global aggregate state
  absl::Mutex lock;
  //! The global aggregate hash table
  std::unique_ptr<PerfectAggregateHashTable> ht;
  std::vector<std::unique_ptr<PerfectAggregateHashTable>> others
    ABSL_GUARDED_BY(lock);

  idx_t most_groups = 0;
  std::unique_ptr<std::atomic<bool>[]> is_found;
  std::optional<irs::SlotLimit> limit;
  ABSL_CACHELINE_ALIGNED std::atomic<idx_t> found_groups{0};
};

class PerfectHashAggregateLocalState : public LocalSinkState {
 public:
  explicit PerfectHashAggregateLocalState(
    const PhysicalPerfectHashAggregate& op) {
    group_chunk.InitializeEmpty(op.group_types);
    if (!op.payload_types.empty()) {
      aggregate_input_chunk.InitializeEmpty(op.payload_types);
    }
  }

  //! The local aggregate hash table
  std::unique_ptr<PerfectAggregateHashTable> ht;
  DataChunk group_chunk;
  DataChunk aggregate_input_chunk;
};

std::unique_ptr<GlobalSinkState>
PhysicalPerfectHashAggregate::GetGlobalSinkState(ClientContext& context) const {
  return std::make_unique<PerfectHashAggregateGlobalState>(*this);
}

std::unique_ptr<LocalSinkState> PhysicalPerfectHashAggregate::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<PerfectHashAggregateLocalState>(*this);
}

SinkResultType PhysicalPerfectHashAggregate::Sink(
  ExecutionContext& context, DataChunk& chunk, OperatorSinkInput& input) const {
  auto& gstate = downCast<PerfectHashAggregateGlobalState>(input.global_state);
  auto& lstate = downCast<PerfectHashAggregateLocalState>(input.local_state);
  if (gstate.HasEnoughGroups()) {
    return SinkResultType::FINISHED;
  }
  DataChunk& group_chunk = lstate.group_chunk;
  DataChunk& aggregate_input_chunk = lstate.aggregate_input_chunk;

  for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
    auto& group = groups[group_idx];
    D_ASSERT(group->GetExpressionType() == ExpressionType::BOUND_REF);
    auto& bound_ref_expr = downCast<BoundReferenceExpression>(*group);
    group_chunk.data[group_idx].Reference(chunk.data[bound_ref_expr.Index()]);
  }
  idx_t aggregate_input_idx = 0;
  for (auto& aggregate : aggregates) {
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    for (auto& child_expr : aggr.GetChildren()) {
      D_ASSERT(child_expr->GetExpressionType() == ExpressionType::BOUND_REF);
      auto& bound_ref_expr = downCast<BoundReferenceExpression>(*child_expr);
      aggregate_input_chunk.data[aggregate_input_idx++].Reference(
        chunk.data[bound_ref_expr.Index()]);
    }
  }
  for (auto& aggregate : aggregates) {
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    if (aggr.GetFilter()) {
      auto it = filter_indexes.find(*aggr.GetFilter());
      D_ASSERT(it != filter_indexes.end());
      aggregate_input_chunk.data[aggregate_input_idx++].Reference(
        chunk.data[it->second]);
    }
  }

  group_chunk.Verify();
  aggregate_input_chunk.Verify();
  D_ASSERT(aggregate_input_chunk.ColumnCount() == 0 ||
           group_chunk.size() == aggregate_input_chunk.size());

  if (!lstate.ht) {
    lstate.ht = CreateHT(Allocator::Get(context.client), context.client);
  }
  lstate.ht->AddChunk(group_chunk, aggregate_input_chunk);
  if (gstate.is_found) {
    gstate.AddFound(lstate.ht->NewGroups());
  } else if (gstate.limit) {
    gstate.limit->Add(lstate.ht->NewGroups());
  }
  return gstate.HasEnoughGroups() ? SinkResultType::FINISHED
                                  : SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalPerfectHashAggregate::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& lstate = downCast<PerfectHashAggregateLocalState>(input.local_state);
  auto& gstate = downCast<PerfectHashAggregateGlobalState>(input.global_state);
  if (!lstate.ht) {
    return SinkCombineResultType::FINISHED;
  }

  if (lstate.ht->CombinesQuickly()) {
    gstate.merge.Add({std::move(lstate.ht)},
                     irs::WeightedPart<PerfectAggregateHashTable>::Merge);
  } else {
    const absl::MutexLock guard{gstate.lock};
    gstate.others.push_back(std::move(lstate.ht));
  }

  return SinkCombineResultType::FINISHED;
}

SinkFinalizeType PhysicalPerfectHashAggregate::Finalize(
  Pipeline&, Event&, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<PerfectHashAggregateGlobalState>(input.global_state);
  std::vector<std::unique_ptr<PerfectAggregateHashTable>> others;
  {
    const absl::MutexLock guard{gstate.lock};
    others.swap(gstate.others);
  }
  gstate.ht = gstate.merge.Take().value;
  if (!gstate.ht && !others.empty()) {
    gstate.ht = std::move(others.front());
    others.erase(others.begin());
  }
  if (!gstate.ht) {
    gstate.ht = CreateHT(Allocator::Get(context), context);
  }
  gstate.ht->Combine(irs::QueryWorkers(context), others);
  if (gstate.limit) {
    gstate.limit->Tighten();
  }
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class PerfectHashAggregateState : public GlobalSourceState {
 public:
  PerfectHashAggregateState() : ht_scan_position(0) {}

  //! The current position to scan the HT for output tuples
  idx_t ht_scan_position;
  std::atomic<idx_t> scanned_slots{0};
};

std::unique_ptr<GlobalSourceState>
PhysicalPerfectHashAggregate::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<PerfectHashAggregateState>();
}

ProgressData PhysicalPerfectHashAggregate::GetProgress(
  ClientContext& context, GlobalSourceState& gstate_p) const {
  auto& state = downCast<PerfectHashAggregateState>(gstate_p);
  auto& gstate = downCast<PerfectHashAggregateGlobalState>(*sink_state);
  return ProgressData{double(state.scanned_slots.load()),
                      double(gstate.ht->Capacity()), false};
}

void PhysicalPerfectHashAggregate::SourceFinished(
  ClientContext& context, GlobalSourceState& gstate_p) const {
  auto& state = downCast<PerfectHashAggregateState>(gstate_p);
  auto& gstate = downCast<PerfectHashAggregateGlobalState>(*sink_state);
  state.scanned_slots = gstate.ht->Capacity();
}

SourceResultType PhysicalPerfectHashAggregate::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& state = downCast<PerfectHashAggregateState>(input.global_state);
  auto& gstate = downCast<PerfectHashAggregateGlobalState>(*sink_state);

  gstate.ht->Scan(state.ht_scan_position, chunk,
                  gstate.limit ? &*gstate.limit : nullptr);
  state.scanned_slots.store(state.ht_scan_position, std::memory_order_relaxed);

  if (chunk.size() > 0) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  } else {
    return SourceResultType::FINISHED;
  }
}

InsertionOrderPreservingMap<std::string>
PhysicalPerfectHashAggregate::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["Groups"] = absl::StrJoin(groups, "\n", ExpressionNameFormatter());
  result["Aggregates"] =
    absl::StrJoin(aggregates, "\n", AggregateNameFormatter());
  if (group_limit.limit.IsValid()) {
    result["Group Limit"] = absl::StrCat(group_limit.limit.GetIndex());
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
