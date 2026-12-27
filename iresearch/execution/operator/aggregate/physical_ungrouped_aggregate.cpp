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

#include "iresearch/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <functional>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/enums/debug_verification_mode.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"
#include "iresearch/execution/operator/aggregate/distinct_aggregate_data.hpp"
#include "iresearch/execution/operator/aggregate/ungrouped_aggregate_state.hpp"
#include "iresearch/execution/radix_partitioned_hashtable.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parallel/base_pipeline_event.hpp"
#include "iresearch/parallel/executor_task.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalUngroupedAggregate::PhysicalUngroupedAggregate(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> expressions,
  idx_t estimated_cardinality, TupleDataValidityType distinct_validity)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::UNGROUPED_AGGREGATE,
                     std::move(types), estimated_cardinality),
    aggregates(std::move(expressions)) {
  distinct_collection_info =
    DistinctAggregateCollectionInfo::Create(aggregates);
  if (!distinct_collection_info) {
    return;
  }
  distinct_data = std::make_unique<DistinctAggregateData>(
    *distinct_collection_info, distinct_validity);
}

//===--------------------------------------------------------------------===//
// Ungrouped Aggregate State
//===--------------------------------------------------------------------===//
UngroupedAggregateState::UngroupedAggregateState(
  const std::vector<std::unique_ptr<Expression>>& aggregate_expressions) {
  counts = std::make_unique<idx_t[]>(aggregate_expressions.size());
  for (idx_t i = 0; i < aggregate_expressions.size(); i++) {
    auto& aggregate = aggregate_expressions[i];
    D_ASSERT(aggregate->GetExpressionClass() ==
             ExpressionClass::BOUND_AGGREGATE);
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    AggregateStateInput state_input(aggr.Function(), aggr.BindInfo().get());
    auto state = std::make_unique_for_overwrite<data_t[]>(
      aggr.Function().GetStateSizeCallback()(state_input));
    data_ptr_t state_ptr = state.get();
    aggr.Function().GetStateInitCallback()(state_input, &state_ptr, 1);
    aggregate_data.push_back(std::move(state));
    bind_data.push_back(aggr.BindInfo() ? aggr.BindInfo()->Copy() : nullptr);
    functions.push_back(aggr.Function());
    aggregate_types.push_back(aggr.GetAggregateType());
    argument_counts.push_back(aggr.GetChildren().size());
#ifdef DEBUG
    counts[i] = 0;
#endif
  }
}

UngroupedAggregateState::UngroupedAggregateState(
  const UngroupedAggregateState& global_state)
  : functions(global_state.functions),
    aggregate_types(global_state.aggregate_types),
    argument_counts(global_state.argument_counts) {
  counts = std::make_unique<idx_t[]>(functions.size());
  for (idx_t i = 0; i < functions.size(); i++) {
    auto& func = functions[i];
    AggregateStateInput state_input(func, global_state.bind_data[i].get());
    auto state = std::make_unique_for_overwrite<data_t[]>(
      func.GetStateSizeCallback()(state_input));
    data_ptr_t state_ptr = state.get();
    func.GetStateInitCallback()(state_input, &state_ptr, 1);
    aggregate_data.push_back(std::move(state));
    bind_data.push_back(
      global_state.bind_data[i] ? global_state.bind_data[i]->Copy() : nullptr);
    counts[i] = 0;
  }
}

UngroupedAggregateState::~UngroupedAggregateState() {
  D_ASSERT(functions.size() == aggregate_data.size());
  for (idx_t i = 0; i < functions.size(); i++) {
    auto destructor = functions[i].GetStateDestructorCallback();
    if (!destructor) {
      continue;
    }
    Vector state_vector(
      Value::POINTER(CastPointerToValue(aggregate_data[i].get())), count_t(1));
    state_vector.SetVectorType(VectorType::FLAT_VECTOR);

    ArenaAllocator allocator(Allocator::DefaultAllocator());
    AggregateInputData aggr_input_data(functions[i], bind_data[i].get(),
                                       allocator);
    destructor(state_vector, aggr_input_data, 1);
  }
}

void UngroupedAggregateState::Move(UngroupedAggregateState& other) {
  other.aggregate_data = std::move(aggregate_data);
  other.bind_data = std::move(bind_data);
  other.functions = std::move(functions);
  other.aggregate_types = std::move(aggregate_types);
  other.argument_counts = std::move(argument_counts);
  other.counts = std::move(counts);
}

//===--------------------------------------------------------------------===//
// Global State
//===--------------------------------------------------------------------===//
class UngroupedAggregateGlobalSinkState : public GlobalSinkState {
 public:
  UngroupedAggregateGlobalSinkState(const PhysicalUngroupedAggregate& op,
                                    ClientContext& client)
    : finished(false), state(BufferAllocator::Get(client), op.aggregates) {
    if (op.distinct_data) {
      const AggregateInput input{op.InputCardinality(),
                                 op.distinct_data->TableCount()};
      distinct_state = std::make_unique<DistinctAggregateState>(
        *op.distinct_data, client, input);
    }
  }

  //! Whether or not the aggregate is finished
  bool finished;
  //! The global aggregate state
  GlobalUngroupedAggregateState state;
  //! The data related to the distinct aggregates (if there are any)
  std::unique_ptr<DistinctAggregateState> distinct_state;
};

GlobalUngroupedAggregateState::~GlobalUngroupedAggregateState() {
  auto* node = pending.exchange(nullptr, std::memory_order_acquire);
  while (node) {
    auto* next = node->next;
    delete node;
    node = next;
  }
}

void GlobalUngroupedAggregateState::Combine(
  LocalUngroupedAggregateState& other) {
  auto node = std::make_unique<PendingState>();
  node->allocator = std::move(other.owned_allocator);
  other.state.Move(node->state);
  auto* raw = node.release();
  raw->next = pending.load(std::memory_order_relaxed);
  while (!pending.compare_exchange_weak(
    raw->next, raw, std::memory_order_release, std::memory_order_relaxed)) {
  }
}

void GlobalUngroupedAggregateState::MergePending() {
  PendingState* combined = nullptr;
  for (auto* node = pending.load(std::memory_order_acquire); node;) {
    auto* next = node->next;
    node->next = combined;
    combined = node;
    node = next;
  }
  pending.store(combined, std::memory_order_relaxed);
  absl::MutexLock glock(lock);
  while (auto* node = pending.load(std::memory_order_relaxed)) {
    if (node->allocator) {
      stored_allocators.push_back(std::move(node->allocator));
    }
    auto& other = node->state;
    for (idx_t aggr_idx = 0; aggr_idx < state.functions.size(); aggr_idx++) {
      if (state.aggregate_types[aggr_idx] == AggregateType::DISTINCT) {
        continue;
      }

      auto& func = state.functions[aggr_idx];
      Vector source_state(Value::POINTER(CastPointerToValue(
                            other.aggregate_data[aggr_idx].get())),
                          count_t(1));
      Vector dest_state(Value::POINTER(CastPointerToValue(
                          state.aggregate_data[aggr_idx].get())),
                        count_t(1));

      AggregateInputData aggr_input_data(
        func, state.bind_data[aggr_idx].get(), allocator,
        AggregateCombineType::ALLOW_DESTRUCTIVE);
      if (!func.HasStateCombineCallback()) {
        throw InternalException(absl::StrCat(
          "Aggregate function ", func.GetName().GetIdentifierName(),
          " does not support combining of states"));
      }
      func.GetStateCombineCallback()(source_state, dest_state, aggr_input_data,
                                     1);
      state.counts[aggr_idx] += other.counts[aggr_idx];
    }
    pending.store(node->next, std::memory_order_relaxed);
    delete node;
  }
}

void GlobalUngroupedAggregateState::CombineDistinct(
  LocalUngroupedAggregateState& other, DistinctAggregateData& distinct_data) {
  absl::MutexLock glock(lock);
  if (other.owned_allocator) {
    stored_allocators.push_back(std::move(other.owned_allocator));
  }
  for (idx_t aggr_idx = 0; aggr_idx < state.functions.size(); aggr_idx++) {
    if (!distinct_data.IsDistinct(aggr_idx)) {
      continue;
    }

    auto& func = state.functions[aggr_idx];
    AggregateInputData aggr_input_data(func, state.bind_data[aggr_idx].get(),
                                       allocator,
                                       AggregateCombineType::ALLOW_DESTRUCTIVE);

    Vector state_vec(Value::POINTER(CastPointerToValue(
                       other.state.aggregate_data[aggr_idx].get())),
                     count_t(1));
    Vector combined_vec(
      Value::POINTER(CastPointerToValue(state.aggregate_data[aggr_idx].get())),
      count_t(1));
    if (!func.HasStateCombineCallback()) {
      throw InternalException(
        absl::StrCat("Aggregate function ", func.GetName().GetIdentifierName(),
                     " does not support combining of states"));
    }
    func.GetStateCombineCallback()(state_vec, combined_vec, aggr_input_data, 1);
    state.counts[aggr_idx] += other.state.counts[aggr_idx];
  }
}

//===--------------------------------------------------------------------===//
// Ungrouped Aggregate Execute State
//===--------------------------------------------------------------------===//
UngroupedAggregateExecuteState::UngroupedAggregateExecuteState(
  ClientContext& context,
  const std::vector<std::unique_ptr<Expression>>& aggregates,
  const std::vector<LogicalType>& child_types)
  : aggregates(aggregates),
    child_executor(context),
    aggregate_input_chunk(),
    filter_set() {
  std::vector<LogicalType> payload_types;
  std::vector<AggregateObject> aggregate_objects;
  auto& allocator = BufferAllocator::Get(context);
  for (auto& aggregate : aggregates) {
    D_ASSERT(aggregate->GetExpressionClass() ==
             ExpressionClass::BOUND_AGGREGATE);
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    // initialize the payload chunk
    for (auto& child : aggr.GetChildren()) {
      if (child->GetExpressionClass() != ExpressionClass::BOUND_REF) {
        written_columns.push_back(payload_types.size());
      }
      payload_types.push_back(child->GetReturnType());
      child_executor.AddExpression(*child);
    }
    aggregate_objects.emplace_back(&aggr);
  }
  if (!payload_types
         .empty()) {  // for select count(*) from t; there is no payload at all
    aggregate_input_chunk.Initialize(allocator, payload_types);
  }
  filter_set.Initialize(context, aggregate_objects, child_types);
}

void UngroupedAggregateExecuteState::Reset() {
  for (auto column : written_columns) {
    aggregate_input_chunk.ResetColumn(column);
  }
}

void UngroupedAggregateExecuteState::Sink(LocalUngroupedAggregateState& state,
                                          DataChunk& input) {
  DataChunk& payload_chunk = aggregate_input_chunk;

  idx_t payload_idx = 0;
  idx_t next_payload_idx = 0;

  for (idx_t aggr_idx = 0; aggr_idx < aggregates.size(); aggr_idx++) {
    auto& aggregate = downCast<BoundAggregateExpression>(*aggregates[aggr_idx]);

    payload_idx = next_payload_idx;
    next_payload_idx = payload_idx + aggregate.GetChildren().size();

    if (aggregate.IsDistinct()) {
      continue;
    }

    idx_t payload_cnt = 0;
    idx_t chunk_count = input.size();
    const SelectionVector* rows = nullptr;
    // resolve the filter (if any)
    if (aggregate.GetFilter()) {
      auto& filtered_data = filter_set.GetFilterData(aggr_idx);
      const auto matches = filtered_data.filter_executor.MatchExpression(input);
      chunk_count = matches.Count();
      if (chunk_count == 0) {
        continue;
      }
      if (chunk_count < input.size() && !aggregate.GetChildren().empty()) {
        matches.Select(nullptr, &filtered_data.true_sel, nullptr);
        rows = &filtered_data.true_sel;
      }
    }

    // resolve the child expressions of the aggregate (if any)
    child_executor.SetChunk(input);
    for (idx_t i = 0; i < aggregate.GetChildren().size(); ++i) {
      child_executor.ExecuteExpression(
        payload_idx + payload_cnt,
        payload_chunk.data[payload_idx + payload_cnt], rows, chunk_count);
      payload_cnt++;
    }

    state.Sink(payload_chunk, payload_idx, aggr_idx, chunk_count);
  }
}

//===--------------------------------------------------------------------===//
// Local State
//===--------------------------------------------------------------------===//
LocalUngroupedAggregateState::LocalUngroupedAggregateState(
  GlobalUngroupedAggregateState& gstate)
  : owned_allocator(std::make_unique<ArenaAllocator>(gstate.client_allocator)),
    allocator(*owned_allocator),
    state(gstate.state),
    repeated_state_vector(LogicalType::POINTER) {}

class UngroupedAggregateLocalSinkState : public LocalSinkState {
 public:
  UngroupedAggregateLocalSinkState(const PhysicalUngroupedAggregate& op,
                                   const std::vector<LogicalType>& child_types,
                                   UngroupedAggregateGlobalSinkState& gstate,
                                   ExecutionContext& context)
    : op(op),
      state(std::make_unique<LocalUngroupedAggregateState>(gstate.state)),
      execute_state(context.client, op.aggregates, child_types) {
    InitializeDistinctAggregates(op, gstate, context);
  }

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate_p) override {
    auto& gstate = downCast<UngroupedAggregateGlobalSinkState>(gstate_p);
    state = std::make_unique<LocalUngroupedAggregateState>(gstate.state);
    execute_state.Reset();
    radix_states.clear();
    InitializeDistinctAggregates(op, gstate, context);
  }

  const PhysicalUngroupedAggregate& op;
  //! The local aggregate state
  std::unique_ptr<LocalUngroupedAggregateState> state;
  //! The ungrouped aggregate execute state
  UngroupedAggregateExecuteState execute_state;
  //! The local sink states of the distinct aggregates hash tables
  std::vector<std::unique_ptr<LocalSinkState>> radix_states;

 public:
  void InitializeDistinctAggregates(
    const PhysicalUngroupedAggregate& op,
    const UngroupedAggregateGlobalSinkState& gstate,
    ExecutionContext& context) {
    if (!op.distinct_data) {
      return;
    }
    auto& data = *op.distinct_data;
    auto& state = *gstate.distinct_state;
    D_ASSERT(!data.radix_tables.empty());

    const idx_t aggregate_count = state.radix_states.size();
    radix_states.resize(aggregate_count);

    auto& distinct_info = *op.distinct_collection_info;

    for (auto& idx : distinct_info.indices) {
      idx_t table_idx = distinct_info.table_map[idx];
      if (data.radix_tables[table_idx] == nullptr) {
        // This aggregate has identical input as another aggregate, so no table
        // is created for it
        continue;
      }
      auto& radix_table = *data.radix_tables[table_idx];
      radix_states[table_idx] = radix_table.GetLocalSinkState(context);
    }
  }
};

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
bool PhysicalUngroupedAggregate::SinkOrderDependent() const {
  return AggregateObject::AnyDependsOnOrder(aggregates);
}

std::unique_ptr<GlobalSinkState> PhysicalUngroupedAggregate::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<UngroupedAggregateGlobalSinkState>(*this, context);
}

std::unique_ptr<LocalSinkState> PhysicalUngroupedAggregate::GetLocalSinkState(
  ExecutionContext& context) const {
  D_ASSERT(sink_state);
  auto& gstate = downCast<UngroupedAggregateGlobalSinkState>(*sink_state);
  return std::make_unique<UngroupedAggregateLocalSinkState>(
    *this, children[0].get().GetTypes(), gstate, context);
}

void PhysicalUngroupedAggregate::SinkDistinct(ExecutionContext& context,
                                              DataChunk& chunk,
                                              OperatorSinkInput& input) const {
  auto& sink = downCast<UngroupedAggregateLocalSinkState>(input.local_state);
  auto& global_sink =
    downCast<UngroupedAggregateGlobalSinkState>(input.global_state);
  D_ASSERT(distinct_data);
  auto& distinct_state = *global_sink.distinct_state;
  auto& distinct_info = *distinct_collection_info;
  auto& distinct_indices = distinct_info.Indices();

  DataChunk empty_chunk;

  auto& distinct_filter = distinct_info.Indices();

  for (auto& idx : distinct_indices) {
    auto& aggregate = downCast<BoundAggregateExpression>(*aggregates[idx]);

    idx_t table_idx = distinct_info.table_map[idx];
    if (!distinct_data->radix_tables[table_idx]) {
      // This distinct aggregate shares its data with another
      continue;
    }
    D_ASSERT(distinct_data->radix_tables[table_idx]);
    auto& radix_table = *distinct_data->radix_tables[table_idx];
    auto& radix_global_sink = *distinct_state.radix_states[table_idx];
    auto& radix_local_sink = *sink.radix_states[table_idx];
    OperatorSinkInput sink_input{radix_global_sink, radix_local_sink,
                                 input.interrupt_state};

    if (aggregate.GetFilter()) {
      // The hashtable can apply a filter, but only on the payload
      // And in our case, we need to filter the groups (the distinct aggr
      // children)

      // Apply the filter before inserting into the hashtable
      auto& filtered_data = sink.execute_state.filter_set.GetFilterData(idx);
      filtered_data.ApplyFilter(chunk, 0, chunk.ColumnCount());

      radix_table.Sink(context, filtered_data.filtered_payload, sink_input,
                       empty_chunk, distinct_filter);
    } else {
      radix_table.Sink(context, chunk, sink_input, empty_chunk,
                       distinct_filter);
    }
  }
}

SinkResultType PhysicalUngroupedAggregate::Sink(
  ExecutionContext& context, DataChunk& chunk, OperatorSinkInput& input) const {
  auto& sink = downCast<UngroupedAggregateLocalSinkState>(input.local_state);

  // perform the aggregation inside the local state
  sink.execute_state.Reset();

  if (distinct_data) {
    SinkDistinct(context, chunk, input);
  }

  sink.execute_state.Sink(*sink.state, chunk);
  return SinkResultType::NEED_MORE_INPUT;
}

void LocalUngroupedAggregateState::Sink(DataChunk& payload_chunk,
                                        idx_t payload_idx, idx_t aggr_idx,
                                        idx_t count) {
  state.counts[aggr_idx] += count;
  auto& func = state.functions[aggr_idx];
  idx_t payload_cnt = state.argument_counts[aggr_idx];
  D_ASSERT(payload_idx + payload_cnt <= payload_chunk.data.size());
  auto start_of_input =
    payload_cnt == 0 ? nullptr : &payload_chunk.data[payload_idx];
  AggregateInputData aggr_input_data(func, state.bind_data[aggr_idx].get(),
                                     allocator);
  auto cluster_update = func.GetStateClusterUpdateCallback();
  if (cluster_update) {
    ClusteredAggr clustered;
    clustered.SetSingleRun(state.aggregate_data[aggr_idx].get(), count);
    aggr_input_data.clustered = &clustered;
    cluster_update(start_of_input, aggr_input_data, payload_cnt, clustered,
                   count);
  } else {
    auto state_ptr = CastPointerToValue(state.aggregate_data[aggr_idx].get());
    auto state_data =
      FlatVector::Writer<uintptr_t>(repeated_state_vector, count);
    for (idx_t i = 0; i < count; i++) {
      state_data.WriteValue(state_ptr);
    }
    func.GetStateUpdateCallback()(start_of_input, aggr_input_data, payload_cnt,
                                  repeated_state_vector, count);
  }
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
void PhysicalUngroupedAggregate::CombineDistinct(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate =
    downCast<UngroupedAggregateGlobalSinkState>(input.global_state);
  auto& lstate = downCast<UngroupedAggregateLocalSinkState>(input.local_state);

  if (!distinct_data) {
    return;
  }
  auto& distinct_state = gstate.distinct_state;
  auto table_count = distinct_data->radix_tables.size();
  for (idx_t table_idx = 0; table_idx < table_count; table_idx++) {
    D_ASSERT(distinct_data->radix_tables[table_idx]);
    auto& radix_table = *distinct_data->radix_tables[table_idx];
    auto& radix_global_sink = *distinct_state->radix_states[table_idx];
    auto& radix_local_sink = *lstate.radix_states[table_idx];

    radix_table.Combine(context, radix_global_sink, radix_local_sink);
  }
}

SinkCombineResultType PhysicalUngroupedAggregate::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate =
    downCast<UngroupedAggregateGlobalSinkState>(input.global_state);
  auto& lstate = downCast<UngroupedAggregateLocalSinkState>(input.local_state);
  D_ASSERT(!gstate.finished);

  // finalize: combine the local state into the global state
  // all aggregates are combinable: we might be doing a parallel aggregate
  // use the combine method to combine the partial aggregates
  OperatorSinkCombineInput distinct_input{gstate, lstate,
                                          input.interrupt_state};
  CombineDistinct(context, distinct_input);

  gstate.state.Combine(*lstate.state);

  auto& client_profiler = QueryProfiler::Get(context.client);
  context.thread.profiler.Flush(*this);
  client_profiler.Flush(context.thread.profiler);

  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
class UngroupedDistinctAggregateFinalizeEvent : public BasePipelineEvent {
 public:
  UngroupedDistinctAggregateFinalizeEvent(
    ClientContext& context, const PhysicalUngroupedAggregate& op_p,
    UngroupedAggregateGlobalSinkState& gstate_p, Pipeline& pipeline_p)
    : BasePipelineEvent(pipeline_p),
      context(context),
      op(op_p),
      gstate(gstate_p),
      tasks_scheduled(0),
      tasks_done(0) {}

 public:
  void Schedule() override;
  void FinalizeTask() {
    absl::MutexLock finalize(lock);
    D_ASSERT(!gstate.finished);
    D_ASSERT(tasks_done < tasks_scheduled);
    if (++tasks_done == tasks_scheduled) {
      gstate.finished = true;
    }
  }

 private:
  ClientContext& context;

  const PhysicalUngroupedAggregate& op;
  UngroupedAggregateGlobalSinkState& gstate;

  absl::Mutex lock;
  idx_t tasks_scheduled;
  idx_t tasks_done;

 public:
  std::vector<std::unique_ptr<GlobalSourceState>> global_source_states;
  //! Per radix table: indexes of the distinct aggregates reading that table
  std::vector<std::vector<idx_t>> table_aggregate_indexes;
};

class UngroupedDistinctAggregateFinalizeTask : public ExecutorTask {
 public:
  UngroupedDistinctAggregateFinalizeTask(
    Executor& executor, std::shared_ptr<Event> event_p,
    const PhysicalUngroupedAggregate& op,
    UngroupedAggregateGlobalSinkState& state_p)
    : ExecutorTask(executor, std::move(event_p)),
      op(op),
      gstate(state_p),
      aggregate_state(gstate.state) {}

  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override;

  std::string TaskType() const override {
    return "UngroupedDistinctAggregateFinalizeTask";
  }

 private:
  TaskExecutionResult AggregateDistinct();

 private:
  const PhysicalUngroupedAggregate& op;
  UngroupedAggregateGlobalSinkState& gstate;

  // Distinct aggregation state
  LocalUngroupedAggregateState aggregate_state;
  idx_t aggregation_idx = 0;
  std::unique_ptr<LocalSourceState> radix_table_lstate;
  bool blocked = false;
};

void UngroupedDistinctAggregateFinalizeEvent::Schedule() {
  D_ASSERT(gstate.distinct_state);
  auto& aggregates = op.aggregates;
  auto& distinct_data = *op.distinct_data;

  idx_t n_tasks = 0;
  table_aggregate_indexes.assign(distinct_data.radix_tables.size(), {});
  for (idx_t agg_idx = 0; agg_idx < aggregates.size(); agg_idx++) {
    // If aggregate is not distinct, skip it
    if (!distinct_data.IsDistinct(agg_idx)) {
      global_source_states.push_back(nullptr);
      continue;
    }
    D_ASSERT(distinct_data.info.table_map.count(agg_idx));

    // Distinct aggregates with equal inputs share a radix table: the first of
    // them owns the table and scans it once for all of them, so only the owner
    // gets a global source state
    auto table_idx = distinct_data.info.table_map.at(agg_idx);
    auto& table_aggregates = table_aggregate_indexes[table_idx];
    table_aggregates.push_back(agg_idx);
    if (table_aggregates.size() > 1) {
      global_source_states.push_back(nullptr);
      continue;
    }
    auto& radix_table_p = *distinct_data.radix_tables[table_idx];
    n_tasks +=
      radix_table_p.MaxThreads(*gstate.distinct_state->radix_states[table_idx]);
    global_source_states.push_back(radix_table_p.GetGlobalSourceState(context));
  }
  n_tasks = std::max<idx_t>(n_tasks, 1);
  n_tasks = std::min<idx_t>(n_tasks, TaskScheduler::QueryThreads(context));

  std::vector<std::shared_ptr<Task>> tasks;
  for (idx_t i = 0; i < n_tasks; i++) {
    tasks.push_back(std::make_unique<UngroupedDistinctAggregateFinalizeTask>(
      pipeline->executor, shared_from_this(), op, gstate));
    tasks_scheduled++;
  }
  SetTasks(std::move(tasks));
}

TaskExecutionResult UngroupedDistinctAggregateFinalizeTask::ExecuteTask(
  TaskExecutionMode mode) {
  auto res = AggregateDistinct();
  if (res == TaskExecutionResult::TASK_BLOCKED) {
    return res;
  }
  event->FinishTask();
  return TaskExecutionResult::TASK_FINISHED;
}

TaskExecutionResult
UngroupedDistinctAggregateFinalizeTask::AggregateDistinct() {
  D_ASSERT(gstate.distinct_state);
  auto& distinct_state = *gstate.distinct_state;
  auto& distinct_data = *op.distinct_data;

  auto& aggregates = op.aggregates;
  auto& state = aggregate_state;

  // Thread-local contexts
  ThreadContext thread_context(executor.context);
  ExecutionContext execution_context(executor.context, thread_context, nullptr);

  auto& finalize_event =
    downCast<UngroupedDistinctAggregateFinalizeEvent>(*event);

  // Now loop through the distinct aggregates, scanning the distinct HTs

  // This needs to be preserved in case the radix_table.GetData blocks
  auto& agg_idx = aggregation_idx;

  for (; agg_idx < aggregates.size(); agg_idx++) {
    // If aggregate is not distinct, skip it
    if (!distinct_data.IsDistinct(agg_idx)) {
      continue;
    }

    // Only the owner of a shared radix table scans it; the distinct rows it
    // reads update the state of every aggregate sharing the table, so
    // non-owners have no global source state
    auto& global_source = finalize_event.global_source_states[agg_idx];
    if (!global_source) {
      continue;
    }

    const auto table_idx = distinct_data.info.table_map.at(agg_idx);
    auto& radix_table = *distinct_data.radix_tables[table_idx];
    auto& aggregate_indexes = finalize_event.table_aggregate_indexes[table_idx];
    if (!blocked) {
      // Because we can block, we need to make sure we preserve this state
      radix_table_lstate = radix_table.GetLocalSourceState(execution_context);
    }
    auto& lstate = *radix_table_lstate;

    auto& sink = *distinct_state.radix_states[table_idx];
    InterruptState interrupt_state(shared_from_this());
    OperatorSourceInput source_input{*global_source, lstate, interrupt_state};

    DataChunk output_chunk;
    output_chunk.Initialize(
      executor.context,
      distinct_state.distinct_output_chunks[table_idx]->GetTypes());

    DataChunk payload_chunk;
    payload_chunk.InitializeEmpty(
      distinct_data.grouped_aggregate_data[table_idx]->group_types);
    payload_chunk.SetChildCardinality(0);

    const idx_t payload_cnt =
      downCast<BoundAggregateExpression>(*aggregates[agg_idx])
        .GetChildren()
        .size();

    while (true) {
      output_chunk.Reset();

      auto res = radix_table.GetData(execution_context, output_chunk, sink,
                                     source_input);
      if (res == SourceResultType::FINISHED) {
        D_ASSERT(output_chunk.size() == 0);
        break;
      } else if (res == SourceResultType::BLOCKED) {
        blocked = true;
        return TaskExecutionResult::TASK_BLOCKED;
      }

      // We dont need to resolve the filter, we already did this in Sink
      for (idx_t i = 0; i < payload_cnt; i++) {
        payload_chunk.data[i].Reference(output_chunk.data[i]);
      }

      // Update the aggregate state of every aggregate that shares this table
      for (const auto aggregate_index : aggregate_indexes) {
        state.Sink(payload_chunk, 0, aggregate_index, output_chunk.size());
      }
    }
    blocked = false;
  }

  // After scanning the distinct HTs, we can combine the thread-local agg states
  // with the thread-global
  gstate.state.CombineDistinct(state, distinct_data);
  finalize_event.FinalizeTask();
  return TaskExecutionResult::TASK_FINISHED;
}

SinkFinalizeType PhysicalUngroupedAggregate::FinalizeDistinct(
  Pipeline& pipeline, Event& event, ClientContext& context,
  GlobalSinkState& gstate_p) const {
  auto& gstate = downCast<UngroupedAggregateGlobalSinkState>(gstate_p);
  D_ASSERT(distinct_data);
  auto& distinct_state = *gstate.distinct_state;

  for (idx_t table_idx = 0; table_idx < distinct_data->radix_tables.size();
       table_idx++) {
    auto& radix_table_p = distinct_data->radix_tables[table_idx];
    auto& radix_state = *distinct_state.radix_states[table_idx];
    radix_table_p->Finalize(context, radix_state);
  }
  auto new_event = std::make_shared<UngroupedDistinctAggregateFinalizeEvent>(
    context, *this, gstate, pipeline);
  event.InsertEvent(std::move(new_event));
  return SinkFinalizeType::READY;
}

SinkFinalizeType PhysicalUngroupedAggregate::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate =
    downCast<UngroupedAggregateGlobalSinkState>(input.global_state);

  if (distinct_data) {
    return FinalizeDistinct(pipeline, event, context, input.global_state);
  }

  D_ASSERT(!gstate.finished);
  gstate.finished = true;
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class UngroupedAggregateGlobalSourceState : public GlobalSourceState {
 public:
  std::atomic<bool> finished{false};
};

std::unique_ptr<GlobalSourceState>
PhysicalUngroupedAggregate::GetGlobalSourceState(ClientContext& context) const {
  return std::make_unique<UngroupedAggregateGlobalSourceState>();
}

ProgressData PhysicalUngroupedAggregate::GetProgress(
  ClientContext& context, GlobalSourceState& gstate) const {
  auto& state = downCast<UngroupedAggregateGlobalSourceState>(gstate);
  return ProgressData{state.finished ? 1.0 : 0.0, 1.0, false};
}

void VerifyNullHandling(
  DataChunk& chunk, UngroupedAggregateState& state,
  const std::vector<std::unique_ptr<Expression>>& aggregates) {
  if (RuntimeOptions::global_verification_mode !=
      DebugVerificationMode::VERIFY_FUNCTIONS) {
    return;
  }
  for (idx_t aggr_idx = 0; aggr_idx < aggregates.size(); aggr_idx++) {
    auto& aggr = downCast<BoundAggregateExpression>(*aggregates[aggr_idx]);
    if (state.counts[aggr_idx] == 0 &&
        aggr.Function().GetNullHandling() ==
          FunctionNullHandling::DEFAULT_NULL_HANDLING) {
      // Default is when 0 values go in, NULL comes out
      UnifiedVectorFormat vdata;
      chunk.data[aggr_idx].ToUnifiedFormat(vdata);
      if (vdata.validity.RowIsValid(vdata.sel->get_index(0))) {
        throw InternalException(
          "VerifyNullHandling failed for aggregate function %s: no rows were "
          "aggregated but the result "
          "is not NULL - aggregates with default NULL handling should return "
          "NULL when no rows are "
          "aggregated",
          aggr.Function().GetName());
      }
    }
  }
}

void GlobalUngroupedAggregateState::Finalize(DataChunk& result,
                                             idx_t column_offset) {
  MergePending();
  result.SetChildCardinality(1);
  for (idx_t aggr_idx = 0; aggr_idx < state.functions.size(); aggr_idx++) {
    auto& func = state.functions[aggr_idx];
    Vector state_vector(
      Value::POINTER(CastPointerToValue(state.aggregate_data[aggr_idx].get())),
      count_t(1));
    AggregateFinalizeInputData aggr_input_data(
      func, state.bind_data[aggr_idx].get(), allocator);
    func.GetStateFinalizeCallback()(state_vector, aggr_input_data,
                                    result.data[column_offset + aggr_idx], 1,
                                    0);
    FlatVector::SetSize(result.data[column_offset + aggr_idx], count_t(1));
  }
}

SourceResultType PhysicalUngroupedAggregate::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& gstate = downCast<UngroupedAggregateGlobalSinkState>(*sink_state);
  D_ASSERT(gstate.finished);

  // initialize the result chunk with the aggregate values
  gstate.state.Finalize(chunk);
  VerifyNullHandling(chunk, gstate.state.state, aggregates);
  downCast<UngroupedAggregateGlobalSourceState>(input.global_state).finished =
    true;

  return SourceResultType::FINISHED;
}

InsertionOrderPreservingMap<std::string>
PhysicalUngroupedAggregate::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["Aggregates"] =
    absl::StrJoin(aggregates, "\n", AggregateNameFormatter());
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
