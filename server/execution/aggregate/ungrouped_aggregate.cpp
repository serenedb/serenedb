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

#include "server/execution/aggregate/ungrouped_aggregate.hpp"

#include <absl/strings/str_join.h>

#include <algorithm>
#include <functional>
#include <optional>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/verification_mode.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/execution/aggregate/distinct_aggregate_data.hpp"
#include "server/execution/aggregate/object.hpp"
#include "server/execution/aggregate/radix_partitioned_hashtable.hpp"
#include "server/execution/aggregate/ungrouped_aggregate_state.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/pipeline/base_event.hpp"
#include "server/execution/pipeline/executor_task.hpp"
#include "server/execution/thread_context.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/reference.hpp"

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
  Allocator& allocator, std::shared_ptr<TupleDataLayout> layout_p)
  : layout(std::move(layout_p)),
    arena(allocator),
    row(arena.AllocateAligned(layout->GetRowWidth())),
    counts(layout->AggregateCount(), 0, arena) {
  Vector address(LogicalType::POINTER, data_ptr_cast(&row), 1);
  RowOperations::InitializeStates(*layout, address,
                                  *FlatVector::IncrementalSelectionVector(), 1);
}

UngroupedAggregateState::~UngroupedAggregateState() {
  if (!layout->HasDestructor()) {
    return;
  }
  RowOperationsState row_state(arena);
  Vector address(LogicalType::POINTER, data_ptr_cast(&row), 1);
  RowOperations::DestroyStates(row_state, *layout, address);
}

void UngroupedAggregateState::Combine(UngroupedAggregateState& other) {
  RowOperationsState row_state(arena);
  Vector source(LogicalType::POINTER, data_ptr_cast(&other.row), 1);
  Vector target(LogicalType::POINTER, data_ptr_cast(&row), 1);
  RowOperations::CombineStates(row_state, *layout, source, target);
  for (idx_t i = 0; i < counts.size(); i++) {
    counts[i] += other.counts[i];
  }
  other.arena.Move(arena);
}

//===--------------------------------------------------------------------===//
// Global State
//===--------------------------------------------------------------------===//
class UngroupedAggregateGlobalSinkState : public GlobalSinkState {
 public:
  UngroupedAggregateGlobalSinkState(const PhysicalUngroupedAggregate& op,
                                    ClientContext& client)
    : state(BufferAllocator::Get(client), op.aggregates) {
    if (op.distinct_data) {
      const AggregateInput input{op.InputCardinality(),
                                 op.distinct_data->radix_tables.size()};
      distinct_state = std::make_unique<DistinctAggregateState>(
        *op.distinct_data, client, input);
    }
  }

  //! Whether or not the aggregate is finished
  bool finished{false};
  //! The global aggregate state
  GlobalUngroupedAggregateState state;
  //! The data related to the distinct aggregates (if there are any)
  std::unique_ptr<DistinctAggregateState> distinct_state;
};

GlobalUngroupedAggregateState::GlobalUngroupedAggregateState(
  Allocator& client_allocator,
  std::span<const std::unique_ptr<Expression>> aggregates)
  : client_allocator(client_allocator),
    layout(std::make_shared<TupleDataLayout>()) {
  TupleDataLayout::Aggregates aggregate_objects;
  aggregate_objects.reserve(aggregates.size());
  for (auto& aggregate : aggregates) {
    aggregate_objects.emplace_back(
      downCast<BoundAggregateExpression>(*aggregate));
  }
  layout->Initialize(std::move(aggregate_objects));
}

void GlobalUngroupedAggregateState::Combine(
  LocalUngroupedAggregateState& other) {
  merge.Add(std::move(other.state));
}

//===--------------------------------------------------------------------===//
// Ungrouped Aggregate Execute State
//===--------------------------------------------------------------------===//
UngroupedAggregateExecuteState::UngroupedAggregateExecuteState(
  ClientContext& context,
  const std::vector<std::unique_ptr<Expression>>& aggregates,
  std::span<const LogicalType> child_types)
  : aggregates(aggregates), child_executor(context) {
  std::vector<LogicalType> payload_types;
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
    filter_set.Add(context,
                   aggr.IsDistinct() ? nullptr : aggr.GetFilter().get(),
                   child_types);
  }
  if (!payload_types
         .empty()) {  // for select count(*) from t; there is no payload at all
    aggregate_input_chunk.Initialize(allocator, payload_types);
  }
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
    idx_t chunk_count;
    // resolve the filter (if any)
    if (aggregate.GetFilter()) {
      auto& filtered_data = filter_set.GetFilterData(aggr_idx);
      chunk_count = filtered_data.ApplyFilter(input);
      if (chunk_count == 0) {
        continue;
      }

      child_executor.SetChunk(filtered_data.filtered_payload);
    } else {
      chunk_count = input.size();
      child_executor.SetChunk(input);
    }

    // resolve the child expressions of the aggregate (if any)
    for (idx_t i = 0; i < aggregate.GetChildren().size(); ++i) {
      child_executor.ExecuteExpression(
        payload_idx + payload_cnt,
        payload_chunk.data[payload_idx + payload_cnt]);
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
  : state(gstate.CreateState()), repeated_state_vector(LogicalType::POINTER) {}

class UngroupedAggregateLocalSinkState : public LocalSinkState {
 public:
  UngroupedAggregateLocalSinkState(const PhysicalUngroupedAggregate& op,
                                   std::span<const LogicalType> child_types,
                                   UngroupedAggregateGlobalSinkState& gstate,
                                   ExecutionContext& context)
    : state(std::make_unique<LocalUngroupedAggregateState>(gstate.state)),
      execute_state(context.client, op.aggregates, child_types) {
    if (op.distinct_data) {
      distinct_state = std::make_unique<DistinctAggregateLocalState>(
        *op.distinct_data, context);
    }
  }

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate_p) override {
    auto& gstate = downCast<UngroupedAggregateGlobalSinkState>(gstate_p);
    state->state = gstate.state.CreateState();
    execute_state.Reset();
    if (distinct_state) {
      gstate.distinct_state->ResetLocalState(context, *distinct_state);
    }
  }

  //! The local aggregate state
  std::unique_ptr<LocalUngroupedAggregateState> state;
  //! The ungrouped aggregate execute state
  UngroupedAggregateExecuteState execute_state;
  //! The local sink states of the distinct aggregates (if there are any)
  std::unique_ptr<DistinctAggregateLocalState> distinct_state;
};

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//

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

SinkResultType PhysicalUngroupedAggregate::Sink(
  ExecutionContext& context, DataChunk& chunk, OperatorSinkInput& input) const {
  auto& sink = downCast<UngroupedAggregateLocalSinkState>(input.local_state);

  // perform the aggregation inside the local state
  sink.execute_state.Reset();

  if (distinct_data) {
    downCast<UngroupedAggregateGlobalSinkState>(input.global_state)
      .distinct_state->Sink(context, chunk, *sink.distinct_state,
                            input.interrupt_state);
  }

  sink.execute_state.Sink(*sink.state, chunk);
  return SinkResultType::NEED_MORE_INPUT;
}

void LocalUngroupedAggregateState::Sink(DataChunk& payload_chunk,
                                        idx_t payload_idx, idx_t aggr_idx,
                                        idx_t count) {
  state->counts[aggr_idx] += count;
  auto& aggregate = state->layout->GetAggregates()[aggr_idx];
  auto& func = aggregate.function;
  const auto address = state->row + state->layout->GetOffsets()[aggr_idx];
  idx_t payload_cnt = aggregate.child_count;
  D_ASSERT(payload_idx + payload_cnt <= payload_chunk.data.size());
  auto start_of_input =
    payload_cnt == 0 ? nullptr : &payload_chunk.data[payload_idx];
  AggregateInputData aggr_input_data(aggregate, state->arena);
  auto cluster_update = func.GetStateClusterUpdateCallback();
  if (cluster_update) {
    ClusteredAggr clustered;
    clustered.SetSingleRun(address, count);
    cluster_update(start_of_input, aggr_input_data, payload_cnt, clustered,
                   count);
  } else {
    FlatVector::SetSize(repeated_state_vector, count);
    std::fill_n(FlatVector::GetDataMutable<data_ptr_t>(repeated_state_vector),
                count, address);
    func.GetStateUpdateCallback()(start_of_input, aggr_input_data, payload_cnt,
                                  repeated_state_vector, count);
  }
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalUngroupedAggregate::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate =
    downCast<UngroupedAggregateGlobalSinkState>(input.global_state);
  auto& lstate = downCast<UngroupedAggregateLocalSinkState>(input.local_state);
  D_ASSERT(!gstate.finished);

  // finalize: combine the local state into the global state
  // all aggregates are combinable: we might be doing a parallel aggregate
  // use the combine method to combine the partial aggregates
  if (distinct_data) {
    gstate.distinct_state->Combine(context, *lstate.distinct_state);
  }

  gstate.state.Combine(*lstate.state);

  QueryProfiler::FlushOperator(context, *this);

  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
class UngroupedDistinctAggregateFinalizeEvent : public BasePipelineEvent {
 public:
  UngroupedDistinctAggregateFinalizeEvent(
    ClientContext& context, UngroupedAggregateGlobalSinkState& gstate_p,
    Pipeline& pipeline_p)
    : BasePipelineEvent(pipeline_p), context(context), gstate(gstate_p) {}

 public:
  void Schedule() override;
  void FinishEvent() override {
    D_ASSERT(!gstate.finished);
    gstate.finished = true;
  }

 private:
  ClientContext& context;

  UngroupedAggregateGlobalSinkState& gstate;

 public:
  std::optional<DistinctAggregateScan> scan;
};

class UngroupedDistinctAggregateFinalizeTask : public ExecutorTask {
 public:
  UngroupedDistinctAggregateFinalizeTask(
    Executor& executor, std::shared_ptr<Event> event_p,
    UngroupedAggregateGlobalSinkState& state_p)
    : ExecutorTask(executor, std::move(event_p)),
      gstate(state_p),
      aggregate_state(gstate.state) {}

  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override;

  std::string TaskType() const override {
    return "UngroupedDistinctAggregateFinalizeTask";
  }

 private:
  UngroupedAggregateGlobalSinkState& gstate;

  // Distinct aggregation state
  LocalUngroupedAggregateState aggregate_state;
  DistinctAggregateScan::Position position;
};

void UngroupedDistinctAggregateFinalizeEvent::Schedule() {
  D_ASSERT(gstate.distinct_state);
  scan.emplace(context, *gstate.distinct_state);
  auto n_tasks = std::max<idx_t>(scan->MaxThreads(), 1);
  n_tasks = std::min<idx_t>(n_tasks, TaskScheduler::QueryThreads(context));

  std::vector<std::shared_ptr<Task>> tasks;
  for (idx_t i = 0; i < n_tasks; i++) {
    tasks.push_back(std::make_unique<UngroupedDistinctAggregateFinalizeTask>(
      pipeline->executor, shared_from_this(), gstate));
  }
  SetTasks(std::move(tasks));
}

TaskExecutionResult UngroupedDistinctAggregateFinalizeTask::ExecuteTask(
  TaskExecutionMode mode) {
  // Thread-local contexts
  ThreadContext thread_context(executor.context);
  ExecutionContext execution_context(executor.context, thread_context, nullptr);
  InterruptState interrupt_state(shared_from_this());

  const auto& finalize_event =
    downCast<UngroupedDistinctAggregateFinalizeEvent>(*event);

  // We dont need to resolve the filter, we already did this in Sink
  const auto result = finalize_event.scan->Read(
    execution_context, interrupt_state, position,
    [&](const DistinctAggregateCollectionInfo::Table& table, DataChunk& rows) {
      for (const auto aggregate_index : table.aggregates) {
        aggregate_state.Sink(rows, 0, aggregate_index, rows.size());
      }
    });
  if (result == TaskExecutionResult::TASK_BLOCKED) {
    return result;
  }

  // After scanning the distinct HTs, we can combine the thread-local agg states
  // with the thread-global
  gstate.state.Combine(aggregate_state);
  event->FinishTask();
  return result;
}

SinkFinalizeType PhysicalUngroupedAggregate::FinalizeDistinct(
  Pipeline& pipeline, Event& event, ClientContext& context,
  GlobalSinkState& gstate_p) const {
  auto& gstate = downCast<UngroupedAggregateGlobalSinkState>(gstate_p);
  D_ASSERT(distinct_data);

  gstate.distinct_state->Finalize(context);
  auto new_event = std::make_shared<UngroupedDistinctAggregateFinalizeEvent>(
    context, gstate, pipeline);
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
  return ProgressData::Of(state.finished, 1);
}

void VerifyNullHandling(
  DataChunk& chunk, UngroupedAggregateState& state,
  std::span<const std::unique_ptr<Expression>> aggregates) {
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
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("VerifyNullHandling failed for aggregate function ",
                  SQLQuotedIdentifier::ToString(aggr.Function().GetName()),
                  ": no rows were aggregated but the result is not NULL - "
                  "aggregates with default NULL handling should return NULL "
                  "when no rows are aggregated"));
      }
    }
  }
}

void GlobalUngroupedAggregateState::Finalize(DataChunk& result,
                                             idx_t column_offset) {
  SDB_ASSERT(!state);
  state = merge.Take();
  if (!state) {
    state = CreateState();
  }
  result.SetChildCardinality(1);
  RowOperationsState row_state(state->arena);
  Vector address(LogicalType::POINTER, data_ptr_cast(&state->row), 1);
  RowOperations::FinalizeStates(row_state, *layout, address, result,
                                column_offset);
}

SourceResultType PhysicalUngroupedAggregate::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& gstate = downCast<UngroupedAggregateGlobalSinkState>(*sink_state);
  D_ASSERT(gstate.finished);

  // initialize the result chunk with the aggregate values
  gstate.state.Finalize(chunk);
  VerifyNullHandling(chunk, *gstate.state.state, aggregates);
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
