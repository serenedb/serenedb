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

#include "server/execution/aggregate/hash_aggregate.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/aggregate/distinct_aggregate_data.hpp"
#include "server/execution/aggregate/group_top_n_table.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/aggregate/top_groups.hpp"
#include "server/execution/pipeline/base_event.hpp"
#include "server/execution/pipeline/executor_task.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

HashAggregateGroupingData::HashAggregateGroupingData(
  GroupingSet& grouping_set_p,
  const GroupedAggregateData& grouped_aggregate_data,
  std::unique_ptr<DistinctAggregateCollectionInfo>& info,
  TupleDataValidityType group_validity, TupleDataValidityType distinct_validity)
  : table_data(std::in_place_type<RadixPartitionedHashTable>, grouping_set_p,
               grouped_aggregate_data, group_validity) {
  if (info) {
    auto nested_validity =
      group_validity == TupleDataValidityType::CANNOT_HAVE_NULL_VALUES &&
          distinct_validity == TupleDataValidityType::CANNOT_HAVE_NULL_VALUES
        ? TupleDataValidityType::CANNOT_HAVE_NULL_VALUES
        : TupleDataValidityType::CAN_HAVE_NULL_VALUES;
    distinct_data = std::make_unique<DistinctAggregateData>(
      *info, grouping_set_p, &grouped_aggregate_data.groups, nested_validity);
  }
}

HashAggregateGroupingGlobalState::HashAggregateGroupingGlobalState(
  const HashAggregateGroupingData& data, ClientContext& context,
  const AggregateInput& input) {
  table_state = data.Visit([&](const auto& table) {
    return table.GetGlobalSinkState(context, input);
  });
  if (data.HasDistinct()) {
    distinct_state = std::make_unique<DistinctAggregateState>(
      *data.distinct_data, context, input);
  }
}

HashAggregateGroupingLocalState::HashAggregateGroupingLocalState(
  const HashAggregateGroupingData& data, ExecutionContext& context) {
  table_state = data.Visit(
    [&](const auto& table) { return table.GetLocalSinkState(context); });
  if (data.HasDistinct()) {
    distinct_state = std::make_unique<DistinctAggregateLocalState>(
      *data.distinct_data, context);
  }
}

static std::vector<LogicalType> CreateGroupChunkTypes(
  std::span<std::unique_ptr<Expression>> groups) {
  std::set<idx_t> group_indices;

  if (groups.empty()) {
    return {};
  }

  for (auto& group : groups) {
    D_ASSERT(group->GetExpressionType() == ExpressionType::BOUND_REF);
    auto& bound_ref = downCast<BoundReferenceExpression>(*group);
    group_indices.insert(bound_ref.Index());
  }
  idx_t highest_index = *group_indices.rbegin();
  std::vector<LogicalType> types(highest_index + 1, LogicalType::SQLNULL);
  for (auto& group : groups) {
    auto& bound_ref = downCast<BoundReferenceExpression>(*group);
    types[bound_ref.Index()] = bound_ref.GetReturnType();
  }
  return types;
}

bool PhysicalHashAggregate::CanSkipRegularSink() const {
  if (grouped_aggregate_data.filter_count != 0) {
    // If we have filters, we can't skip the regular sink, because we might lose
    // groups otherwise.
    return false;
  }
  if (grouped_aggregate_data.aggregates.empty()) {
    // When there are no aggregates, we have to add to the main ht right away
    return false;
  }
  if (!non_distinct_filter.empty()) {
    return false;
  }
  return true;
}

PhysicalHashAggregate::PhysicalHashAggregate(
  PhysicalPlan& physical_plan, ClientContext& context,
  std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> expressions,
  std::vector<std::unique_ptr<Expression>> groups_p,
  std::vector<GroupingSet> grouping_sets_p,
  std::vector<std::vector<ProjectionIndex>> grouping_functions_p,
  idx_t estimated_cardinality, TupleDataValidityType group_validity,
  TupleDataValidityType distinct_validity, GroupLimit group_limit)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::HASH_GROUP_BY,
                     std::move(types), estimated_cardinality),
    grouping_sets(std::move(grouping_sets_p)) {
  // get a list of all aggregates to be computed
  const idx_t group_count = groups_p.size();
  if (grouping_sets.empty()) {
    GroupingSet set;
    for (idx_t i = 0; i < group_count; i++) {
      set.insert(ProjectionIndex(i));
    }
    grouping_sets.push_back(std::move(set));
  }
  input_group_types = CreateGroupChunkTypes(groups_p);

  grouped_aggregate_data.InitializeGroupby(std::move(groups_p),
                                           std::move(expressions),
                                           std::move(grouping_functions_p));
  grouped_aggregate_data.group_limit = std::move(group_limit);

  auto& aggregates = grouped_aggregate_data.aggregates;
  for (idx_t i = 0; i < aggregates.size(); i++) {
    auto& aggregate = aggregates[i];
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    if (aggr.GetAggregateType() == AggregateType::NON_DISTINCT) {
      non_distinct_filter.push_back(i);
    } else if (!aggr.IsDistinct()) {  // LCOV_EXCL_START
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("AggregateType not implemented in PhysicalHashAggregate"));
    }  // LCOV_EXCL_STOP
  }
  distinct_collection_info =
    DistinctAggregateCollectionInfo::Create(grouped_aggregate_data.aggregates);

  payload_columns = AggregateObject::BindPayload(aggregates);

  for (auto& grouping_set : grouping_sets) {
    groupings.emplace_back(grouping_set, grouped_aggregate_data,
                           distinct_collection_info, group_validity,
                           distinct_validity);
  }
}

static bool KnowsRows(ClientContext& context, const PhysicalOperator& op) {
  if (op.type == PhysicalOperatorType::PROJECTION) {
    return KnowsRows(context, op.children[0]);
  }
  if (op.type != PhysicalOperatorType::TABLE_SCAN) {
    return false;
  }
  const auto& scan = downCast<PhysicalTableScan>(op);
  const auto table =
    scan.function.cardinality
      ? scan.function.cardinality(context, scan.bind_data.get())
      : nullptr;
  return table && table->has_max_cardinality &&
         scan.estimated_cardinality >= table->max_cardinality;
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class HashAggregateGlobalSinkState : public GlobalSinkState {
 public:
  HashAggregateGlobalSinkState(const PhysicalHashAggregate& op,
                               ClientContext& context)
    : op(op) {
    AggregateInput input{
      .rows = op.InputCardinality(),
      .tables = op.groupings.size(),
      .knows_rows = !op.children.empty() && KnowsRows(context, op.children[0])};
    for (const auto& grouping : op.groupings) {
      input.tables += grouping.HasDistinct()
                        ? grouping.distinct_data->radix_tables.size()
                        : 0;
    }
    grouping_states.reserve(op.groupings.size());
    for (const auto& grouping : op.groupings) {
      grouping_states.emplace_back(grouping, context, input);
    }
    if (op.top_groups) {
      op.top_groups->Start();
    }
  }
  ~HashAggregateGlobalSinkState() override {
    if (op.top_groups) {
      op.top_groups->Stop();
    }
  }

  //! Whether or not the aggregate is finished
  bool finished = false;
  const PhysicalHashAggregate& op;
  std::vector<HashAggregateGroupingGlobalState> grouping_states;

  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& context) override {
    ResetForThreads(context, TaskScheduler::QueryThreads(context));
  }

  void ForEachTable(const auto& func) {
    for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size();
         grouping_idx++) {
      auto& grouping = op.groupings[grouping_idx];
      auto& grouping_state = grouping_states[grouping_idx];
      grouping.Visit(
        [&](const auto& table) { func(table, *grouping_state.table_state); });
      if (!grouping.HasDistinct()) {
        continue;
      }
      auto& distinct_state = *grouping_state.distinct_state;
      for (idx_t table_idx = 0; table_idx < distinct_state.radix_states.size();
           table_idx++) {
        func(*distinct_state.data.radix_tables[table_idx],
             *distinct_state.radix_states[table_idx]);
      }
    }
  }

  void ResetForThreads(ClientContext& context, idx_t thread_count) override {
    ForEachTable([&](const auto& table, GlobalSinkState& table_state) {
      table.ResetGlobalSinkState(context, table_state, thread_count);
    });
    finished = false;
    GlobalSinkState::Reset(context);
  }

  void AdjustRescheduledWorkers(ClientContext& context,
                                idx_t scheduled_workers) override {
    ForEachTable([&](const auto& table, GlobalSinkState& table_state) {
      table.AdjustScheduledWorkers(context, table_state, scheduled_workers);
    });
  }
};

class HashAggregateLocalSinkState : public LocalSinkState {
 public:
  HashAggregateLocalSinkState(const PhysicalHashAggregate& op,
                              ExecutionContext& context)
    : op(op) {
    auto& payload_types = op.grouped_aggregate_data.payload_types;
    if (!payload_types.empty()) {
      aggregate_input_chunk.InitializeEmpty(payload_types);
    }

    grouping_states.reserve(op.groupings.size());
    for (auto& grouping : op.groupings) {
      grouping_states.emplace_back(grouping, context);
    }
  }

  const PhysicalHashAggregate& op;
  DataChunk aggregate_input_chunk;
  std::vector<HashAggregateGroupingLocalState> grouping_states;

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate_p) override {
    auto& gstate = downCast<HashAggregateGlobalSinkState>(gstate_p);
    // Sink repopulates every aggregate-input column by reference before use, so
    // we just clear it here. Use Reset() rather than SetChildCardinality(0):
    // the chunk may still hold non-flat (e.g. dictionary) references from a
    // previous iteration that SetChildCardinality cannot resize.
    aggregate_input_chunk.Reset();
    for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size();
         grouping_idx++) {
      auto& grouping = op.groupings[grouping_idx];
      auto& grouping_gstate = gstate.grouping_states[grouping_idx];
      auto& grouping_state = grouping_states[grouping_idx];
      grouping.Visit([&](const auto& table) {
        table.ResetLocalSinkState(context, *grouping_gstate.table_state,
                                  *grouping_state.table_state);
      });
      if (grouping.HasDistinct()) {
        grouping_gstate.distinct_state->ResetLocalState(
          context, *grouping_state.distinct_state);
      }
    }
  }
};

bool PhysicalHashAggregate::TryFuseTopN(ClientContext& context, idx_t offset) {
  auto& data = grouped_aggregate_data;
  D_ASSERT(data.group_limit.limit.GetIndex() != 0);
  D_ASSERT(groupings.size() == 1 && !groupings[0].HasDistinct());
  auto& grouping = groupings[0];
  if (!GroupTopNTable::Fits(context, data, grouping.Table().GetLayout())) {
    return false;
  }
  auto group_limit = data.group_limit;
  if (!group_limit.by_hash) {
    group_limit.columns = group_limit.KeyColumns(data.groups.size());
    group_limit.order = group_limit.KeyOrder(group_limit.columns.size());
  }
  if (!group_limit.needs_order) {
    data.group_limit = GroupLimit();
    data.group_limit.limit = group_limit.limit;
  }
  const auto group_validity = grouping.Table().group_validity;
  const auto is_sorted = GroupTopNTable::Sorts(context, data, group_limit);
  grouping.table_data.emplace<GroupTopNTable>(
    grouping_sets[0], data, group_validity, std::move(group_limit), is_sorted,
    is_sorted ? offset : 0);
  return true;
}

optional_ptr<PhysicalHashAggregate> PhysicalHashAggregate::GetLimitable(
  PhysicalOperator& plan) {
  auto& input = PhysicalProjection::InputOf(plan);
  if (input.type != PhysicalOperatorType::HASH_GROUP_BY) {
    return nullptr;
  }
  auto& aggregate = downCast<PhysicalHashAggregate>(input);
  auto& data = aggregate.grouped_aggregate_data;
  if (!GroupedAggregateData::CanLimitGroups(
        data.groups, data.aggregates, aggregate.grouping_sets,
        !data.GetGroupingFunctions().empty()) ||
      aggregate.groupings[0].ReturnsTopGroups()) {
    return nullptr;
  }
  return &aggregate;
}

static optional_idx RecodedColumn(const Expression& expr) {
  const auto keeps_order = [](const LogicalType& type) {
    return TypeIsIntegral(type.InternalType()) ||
           type.id() == LogicalTypeId::VARCHAR;
  };
  const auto input = CMUtils::GetWrappedInput(expr);
  if (!input || input->GetExpressionType() != ExpressionType::BOUND_REF ||
      !keeps_order(expr.GetReturnType()) ||
      !keeps_order(input->GetReturnType())) {
    return optional_idx();
  }
  return downCast<BoundReferenceExpression>(*input).Index();
}

PhysicalHashAggregate::AggregateColumnSource
PhysicalHashAggregate::AggregateColumn(PhysicalOperator& plan, idx_t column) {
  AggregateColumnSource result;
  for (std::reference_wrapper<PhysicalOperator> node = plan;
       node.get().type == PhysicalOperatorType::PROJECTION;
       node = node.get().children[0].get()) {
    auto& expr = *downCast<PhysicalProjection>(node.get()).select_list[column];
    if (expr.GetExpressionType() == ExpressionType::BOUND_REF) {
      column = downCast<BoundReferenceExpression>(expr).Index();
      continue;
    }
    const auto source = RecodedColumn(expr);
    if (!source.IsValid()) {
      return AggregateColumnSource();
    }
    column = source.GetIndex();
    result.recoded = true;
  }
  result.column = column;
  return result;
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
std::unique_ptr<GlobalSinkState> PhysicalHashAggregate::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<HashAggregateGlobalSinkState>(*this, context);
}

std::unique_ptr<LocalSinkState> PhysicalHashAggregate::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<HashAggregateLocalSinkState>(*this, context);
}

SinkResultType PhysicalHashAggregate::Sink(ExecutionContext& context,
                                           DataChunk& chunk,
                                           OperatorSinkInput& input) const {
  auto& local_state = downCast<HashAggregateLocalSinkState>(input.local_state);
  auto& global_state =
    downCast<HashAggregateGlobalSinkState>(input.global_state);

  if (distinct_collection_info) {
    for (idx_t i = 0; i < groupings.size(); i++) {
      global_state.grouping_states[i].distinct_state->Sink(
        context, chunk, *local_state.grouping_states[i].distinct_state,
        input.interrupt_state);
    }
  }

  if (CanSkipRegularSink()) {
    return SinkResultType::NEED_MORE_INPUT;
  }

  DataChunk& aggregate_input_chunk = local_state.aggregate_input_chunk;
  aggregate_input_chunk.ReferenceColumns(chunk, payload_columns);
  aggregate_input_chunk.SetChildCardinality(chunk.size());
  aggregate_input_chunk.Verify();

  // For every grouping set there is one radix_table
  auto result = SinkResultType::FINISHED;
  for (idx_t i = 0; i < groupings.size(); i++) {
    auto& grouping_global_state = global_state.grouping_states[i];
    auto& grouping_local_state = local_state.grouping_states[i];
    InterruptState interrupt_state;
    OperatorSinkInput sink_input{*grouping_global_state.table_state,
                                 *grouping_local_state.table_state,
                                 interrupt_state};

    const auto table_result = groupings[i].Visit([&](const auto& table) {
      return table.Sink(context, chunk, sink_input, aggregate_input_chunk,
                        non_distinct_filter);
    });
    if (table_result != SinkResultType::FINISHED) {
      result = table_result;
    }
  }

  return result;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalHashAggregate::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate = downCast<HashAggregateGlobalSinkState>(input.global_state);
  auto& llstate = downCast<HashAggregateLocalSinkState>(input.local_state);
  if (top_groups && !top_groups->KeepsGroups()) {
    return SinkCombineResultType::FINISHED;
  }
  if (top_groups && top_groups->ReadsWinners()) {
    top_groups->Counts()->AddGroups(
      std::get<RadixPartitionedHashTable>(groupings[0].table_data)
        .CountGroups(context.client, *llstate.grouping_states[0].table_state));
  }

  if (distinct_collection_info) {
    for (idx_t i = 0; i < groupings.size(); i++) {
      gstate.grouping_states[i].distinct_state->Combine(
        context, *llstate.grouping_states[i].distinct_state);
    }
  }

  if (CanSkipRegularSink()) {
    return SinkCombineResultType::FINISHED;
  }
  for (idx_t i = 0; i < groupings.size(); i++) {
    auto& grouping_gstate = gstate.grouping_states[i];
    auto& grouping_lstate = llstate.grouping_states[i];

    groupings[i].Visit([&](const auto& table) {
      table.Combine(context, *grouping_gstate.table_state,
                    *grouping_lstate.table_state);
    });
  }

  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
class HashAggregateFinalizeEvent : public BasePipelineEvent {
 public:
  //! "Regular" Finalize Event that is scheduled after combining the
  //! thread-local distinct HTs
  HashAggregateFinalizeEvent(ClientContext& context, Pipeline* pipeline_p,
                             const PhysicalHashAggregate& op_p,
                             HashAggregateGlobalSinkState& gstate_p)
    : BasePipelineEvent(*pipeline_p),
      context(context),
      op(op_p),
      gstate(gstate_p) {}

 public:
  void Schedule() override;

 private:
  ClientContext& context;

  const PhysicalHashAggregate& op;
  HashAggregateGlobalSinkState& gstate;
};

class HashAggregateFinalizeTask : public ExecutorTask {
 public:
  HashAggregateFinalizeTask(ClientContext& context, Pipeline& pipeline,
                            std::shared_ptr<Event> event_p,
                            const PhysicalHashAggregate& op,
                            HashAggregateGlobalSinkState& state_p)
    : ExecutorTask(pipeline.executor, std::move(event_p)),
      context(context),
      pipeline(pipeline),
      op(op),
      gstate(state_p) {}

 public:
  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override;

  std::string TaskType() const override { return "HashAggregateFinalizeTask"; }

 private:
  ClientContext& context;
  Pipeline& pipeline;

  const PhysicalHashAggregate& op;
  HashAggregateGlobalSinkState& gstate;
};

void HashAggregateFinalizeEvent::Schedule() {
  std::vector<std::shared_ptr<Task>> tasks;
  tasks.push_back(std::make_unique<HashAggregateFinalizeTask>(
    context, *pipeline, shared_from_this(), op, gstate));
  D_ASSERT(!tasks.empty());
  SetTasks(std::move(tasks));
}

TaskExecutionResult HashAggregateFinalizeTask::ExecuteTask(
  TaskExecutionMode mode) {
  op.FinalizeInternal(pipeline, *event, context, gstate, false);
  D_ASSERT(!gstate.finished);
  gstate.finished = true;
  event->FinishTask();
  return TaskExecutionResult::TASK_FINISHED;
}

class HashAggregateDistinctFinalizeEvent : public BasePipelineEvent {
 public:
  //! Distinct Finalize Event that is scheduled if we have distinct aggregates
  HashAggregateDistinctFinalizeEvent(ClientContext& context,
                                     Pipeline& pipeline_p,
                                     const PhysicalHashAggregate& op_p,
                                     HashAggregateGlobalSinkState& gstate_p)
    : BasePipelineEvent(pipeline_p),
      context(context),
      op(op_p),
      gstate(gstate_p) {}

 public:
  void Schedule() override;
  void FinishEvent() override;

 private:
  ClientContext& context;

  const PhysicalHashAggregate& op;
  HashAggregateGlobalSinkState& gstate;

 public:
  //! The scan of the distinct rows of every grouping
  std::vector<DistinctAggregateScan> scans;
  //! Where every aggregate reads its input in the aggregate input chunk
  std::vector<idx_t> payload_indexes;
};

class HashAggregateDistinctFinalizeTask : public ExecutorTask {
 public:
  HashAggregateDistinctFinalizeTask(Pipeline& pipeline,
                                    std::shared_ptr<Event> event_p,
                                    const PhysicalHashAggregate& op,
                                    HashAggregateGlobalSinkState& state_p)
    : ExecutorTask(pipeline.executor, std::move(event_p)),
      pipeline(pipeline),
      op(op),
      gstate(state_p) {}

 public:
  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override;

  std::string TaskType() const override {
    return "HashAggregateDistinctFinalizeTask";
  }

 private:
  TaskExecutionResult AggregateDistinctGrouping();

 private:
  Pipeline& pipeline;

  const PhysicalHashAggregate& op;
  HashAggregateGlobalSinkState& gstate;

  std::unique_ptr<LocalSinkState> local_sink_state;
  idx_t grouping_idx = 0;
  DistinctAggregateScan::Position position;
};

void HashAggregateDistinctFinalizeEvent::Schedule() {
  idx_t payload_index = 0;
  for (const auto& aggregate : op.grouped_aggregate_data.aggregates) {
    payload_indexes.push_back(payload_index);
    payload_index +=
      downCast<BoundAggregateExpression>(*aggregate).GetChildren().size();
  }

  idx_t n_tasks = 0;
  scans.reserve(op.groupings.size());
  for (const auto& grouping_state : gstate.grouping_states) {
    D_ASSERT(grouping_state.distinct_state);
    n_tasks +=
      scans.emplace_back(context, *grouping_state.distinct_state).MaxThreads();
  }
  n_tasks = std::max<idx_t>(n_tasks, 1);
  n_tasks = std::min<idx_t>(n_tasks, TaskScheduler::QueryThreads(context));
  std::vector<std::shared_ptr<Task>> tasks;
  for (idx_t i = 0; i < n_tasks; i++) {
    tasks.push_back(std::make_unique<HashAggregateDistinctFinalizeTask>(
      *pipeline, shared_from_this(), op, gstate));
  }
  SetTasks(std::move(tasks));
}

void HashAggregateDistinctFinalizeEvent::FinishEvent() {
  // Now that everything is added to the main ht, we can actually finalize
  auto new_event = std::make_shared<HashAggregateFinalizeEvent>(
    context, pipeline.get(), op, gstate);
  this->InsertEvent(std::move(new_event));
}

TaskExecutionResult HashAggregateDistinctFinalizeTask::ExecuteTask(
  TaskExecutionMode mode) {
  for (; grouping_idx < op.groupings.size(); grouping_idx++) {
    auto res = AggregateDistinctGrouping();
    if (res == TaskExecutionResult::TASK_BLOCKED) {
      return res;
    }
    D_ASSERT(res == TaskExecutionResult::TASK_FINISHED);
    position = {};
    local_sink_state = nullptr;
  }
  event->FinishTask();
  return TaskExecutionResult::TASK_FINISHED;
}

TaskExecutionResult
HashAggregateDistinctFinalizeTask::AggregateDistinctGrouping() {
  D_ASSERT(op.distinct_collection_info);

  auto& grouping_data = op.groupings[grouping_idx];

  // Thread-local contexts
  ThreadContext thread_context(executor.context);
  ExecutionContext execution_context(executor.context, thread_context,
                                     &pipeline);

  // Sink state to sink into global HTs
  InterruptState interrupt_state(shared_from_this());
  auto& global_sink_state = *gstate.grouping_states[grouping_idx].table_state;
  if (!local_sink_state) {
    local_sink_state = grouping_data.Visit([&](const auto& table) {
      return table.GetLocalSinkState(execution_context);
    });
  }
  OperatorSinkInput sink_input{global_sink_state, *local_sink_state,
                               interrupt_state};

  // Create a chunk that mimics the 'input' chunk in Sink, for storing the group
  // vectors
  DataChunk group_chunk;
  if (!op.input_group_types.empty()) {
    group_chunk.Initialize(executor.context, op.input_group_types);
  }

  const auto& groups = op.grouped_aggregate_data.groups;

  DataChunk aggregate_input_chunk;
  const auto& payload_types = op.grouped_aggregate_data.payload_types;
  if (!payload_types.empty()) {
    aggregate_input_chunk.Initialize(executor.context, payload_types);
  }

  const auto& finalize_event =
    downCast<HashAggregateDistinctFinalizeEvent>(*event);

  // Fetch all the data from the aggregate hts, and Sink it into the main ht
  const auto result = finalize_event.scans[grouping_idx].Read(
    execution_context, interrupt_state, position,
    [&](const DistinctAggregateCollectionInfo::Table& table, DataChunk& rows) {
      group_chunk.Reset();
      aggregate_input_chunk.Reset();

      for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
        auto& bound_ref_expr =
          downCast<BoundReferenceExpression>(*groups[group_idx]);
        group_chunk.data[bound_ref_expr.Index()].Reference(
          rows.data[group_idx]);
      }

      const auto arguments = std::span(rows.data).subspan(groups.size());
      for (const auto aggregate_index : table.aggregates) {
        const auto payload_index =
          finalize_event.payload_indexes[aggregate_index];
        for (idx_t i = 0; i < arguments.size(); i++) {
          aggregate_input_chunk.data[payload_index + i].Reference(arguments[i]);
        }
      }
      aggregate_input_chunk.SetChildCardinality(rows.size());

      grouping_data.Visit([&](const auto& grouping_table) {
        grouping_table.Sink(execution_context, group_chunk, sink_input,
                            aggregate_input_chunk, table.aggregates);
      });
    });
  if (result == TaskExecutionResult::TASK_BLOCKED) {
    return result;
  }
  grouping_data.Visit([&](const auto& table) {
    table.Combine(execution_context, global_sink_state, *local_sink_state);
  });
  return result;
}

SinkFinalizeType PhysicalHashAggregate::FinalizeDistinct(
  Pipeline& pipeline, Event& event, ClientContext& context,
  GlobalSinkState& gstate_p) const {
  auto& gstate = downCast<HashAggregateGlobalSinkState>(gstate_p);
  D_ASSERT(distinct_collection_info);

  for (const auto& grouping_state : gstate.grouping_states) {
    grouping_state.distinct_state->Finalize(context);
  }
  auto new_event = std::make_shared<HashAggregateDistinctFinalizeEvent>(
    context, pipeline, *this, gstate);
  event.InsertEvent(std::move(new_event));
  return SinkFinalizeType::READY;
}

SinkFinalizeType PhysicalHashAggregate::FinalizeInternal(
  Pipeline& pipeline, Event& event, ClientContext& context,
  GlobalSinkState& gstate_p, bool check_distinct) const {
  auto& gstate = downCast<HashAggregateGlobalSinkState>(gstate_p);

  if (check_distinct && distinct_collection_info) {
    // There are distinct aggregates
    // If these are partitioned those need to be combined first
    // Then we Finalize again, skipping this step
    return FinalizeDistinct(pipeline, event, context, gstate_p);
  }

  for (idx_t i = 0; i < groupings.size(); i++) {
    auto& grouping = groupings[i];
    auto& grouping_gstate = gstate.grouping_states[i];
    grouping.Visit([&](const auto& table) {
      table.Finalize(context, *grouping_gstate.table_state);
    });
  }
  return SinkFinalizeType::READY;
}

SinkFinalizeType PhysicalHashAggregate::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  if (top_groups &&
      top_groups->StartNextRead(
        pipeline, event, context, [&](const idx_t threads) {
          downCast<HashAggregateGlobalSinkState>(input.global_state)
            .ResetForThreads(context, threads);
        })) {
    return SinkFinalizeType::READY;
  }
  return FinalizeInternal(pipeline, event, context, input.global_state, true);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class HashAggregateGlobalSourceState : public GlobalSourceState {
 public:
  HashAggregateGlobalSourceState(ClientContext& context,
                                 const PhysicalHashAggregate& op)
    : op(op) {
    for (auto& grouping : op.groupings) {
      radix_states.push_back(grouping.Visit([&](const auto& table) {
        return table.GetGlobalSourceState(context);
      }));
    }
    ResetState(context);
  }

  const PhysicalHashAggregate& op;
  std::atomic<idx_t> state_index;
  std::atomic<idx_t> reading_threads;

  std::vector<std::unique_ptr<GlobalSourceState>> radix_states;

 private:
  void ResetState(ClientContext& context) {
    state_index = 0;
    reading_threads = 0;
    for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size();
         grouping_idx++) {
      op.groupings[grouping_idx].Visit([&](const auto& table) {
        table.ResetGlobalSourceState(context, *radix_states[grouping_idx]);
      });
    }
    GlobalSourceState::Reset(context);
  }

 public:
  idx_t MaxThreads() override {
    // If there are no tables, we only need one thread.
    if (op.groupings.empty()) {
      return 1;
    }

    auto& ht_state = downCast<HashAggregateGlobalSinkState>(*op.sink_state);
    idx_t threads = 0;
    for (size_t sidx = 0; sidx < op.groupings.size(); ++sidx) {
      auto& grouping = op.groupings[sidx];
      auto& grouping_gstate = ht_state.grouping_states[sidx];
      threads += grouping.Visit([&](const auto& table) {
        return table.MaxThreads(*grouping_gstate.table_state);
      });
    }
    return std::max<idx_t>(1, threads);
  }

  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& context) override { ResetState(context); }
};

std::unique_ptr<GlobalSourceState> PhysicalHashAggregate::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<HashAggregateGlobalSourceState>(context, *this);
}

class HashAggregateLocalSourceState : public LocalSourceState {
 public:
  explicit HashAggregateLocalSourceState(ExecutionContext& context,
                                         const PhysicalHashAggregate& op,
                                         GlobalSourceState& gstate)
    : op(op) {
    for (auto& grouping : op.groupings) {
      radix_states.push_back(grouping.Visit(
        [&](const auto& table) { return table.GetLocalSourceState(context); }));
    }
    ResetState();
  }

  const PhysicalHashAggregate& op;
  optional_idx radix_idx;
  bool is_reading;
  std::vector<std::unique_ptr<LocalSourceState>> radix_states;

 private:
  void ResetState() {
    radix_idx.SetInvalid();
    is_reading = false;
  }

 public:
  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSourceState& gstate) override {
    ResetState();
    for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size();
         grouping_idx++) {
      op.groupings[grouping_idx].Visit([&](const auto& table) {
        table.ResetLocalSourceState(context, *radix_states[grouping_idx]);
      });
    }
  }
};

std::unique_ptr<LocalSourceState> PhysicalHashAggregate::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  return std::make_unique<HashAggregateLocalSourceState>(context, *this,
                                                         gstate);
}

SourceResultType PhysicalHashAggregate::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& sink_gstate = downCast<HashAggregateGlobalSinkState>(*sink_state);
  auto& gstate = downCast<HashAggregateGlobalSourceState>(input.global_state);
  auto& lstate = downCast<HashAggregateLocalSourceState>(input.local_state);
  if (!std::exchange(lstate.is_reading, true)) {
    gstate.reading_threads.fetch_add(1);
  }
  if (gstate.enough_rows.load()) {
    return SourceResultType::FINISHED;
  }
  while (true) {
    if (!lstate.radix_idx.IsValid()) {
      lstate.radix_idx = gstate.state_index.load();
    }
    const auto radix_idx = lstate.radix_idx.GetIndex();
    if (radix_idx >= groupings.size()) {
      break;
    }

    auto& grouping = groupings[radix_idx];
    auto& grouping_gstate = sink_gstate.grouping_states[radix_idx];

    OperatorSourceInput source_input{*gstate.radix_states[radix_idx],
                                     *lstate.radix_states[radix_idx],
                                     input.interrupt_state};
    const auto res = grouping.Visit([&](const auto& table) {
      return table.GetData(context, chunk, *grouping_gstate.table_state,
                           source_input);
    });
    if (res == SourceResultType::BLOCKED) {
      return res;
    }
    if (chunk.size() != 0) {
      return SourceResultType::HAVE_MORE_OUTPUT;
    }

    // move to the next table
    absl::MutexLock guard(gstate.lock);
    lstate.radix_idx = lstate.radix_idx.GetIndex() + 1;
    if (lstate.radix_idx.GetIndex() > gstate.state_index) {
      // we have not yet worked on the table
      // move the global index forwards
      gstate.state_index = lstate.radix_idx.GetIndex();
    }
    lstate.radix_idx = gstate.state_index.load();
  }

  return chunk.size() == 0 ? SourceResultType::FINISHED
                           : SourceResultType::HAVE_MORE_OUTPUT;
}

void PhysicalHashAggregate::LocalSourceFinished(
  ExecutionContext&, GlobalSourceState& gstate_p,
  LocalSourceState& lstate_p) const {
  auto& gstate = downCast<HashAggregateGlobalSourceState>(gstate_p);
  auto& lstate = downCast<HashAggregateLocalSourceState>(lstate_p);
  if (!std::exchange(lstate.is_reading, false)) {
    return;
  }
  const auto is_done =
    gstate.enough_rows.load() || gstate.state_index.load() >= groupings.size();
  if (gstate.reading_threads.fetch_sub(1) != 1 || !is_done) {
    return;
  }
  auto& sink = downCast<HashAggregateGlobalSinkState>(*sink_state);
  for (idx_t i = 0; i < groupings.size(); ++i) {
    if (const auto table =
          std::get_if<GroupTopNTable>(&groupings[i].table_data)) {
      table->Release(*sink.grouping_states[i].table_state);
    }
  }
}

ProgressData PhysicalHashAggregate::GetProgress(
  ClientContext& context, GlobalSourceState& gstate_p) const {
  auto& sink_gstate = downCast<HashAggregateGlobalSinkState>(*sink_state);
  auto& gstate = downCast<HashAggregateGlobalSourceState>(gstate_p);
  ProgressData progress;
  for (idx_t radix_idx = 0; radix_idx < groupings.size(); radix_idx++) {
    progress.Add(groupings[radix_idx].Visit([&](const auto& table) {
      return table.GetProgress(
        context, *sink_gstate.grouping_states[radix_idx].table_state,
        *gstate.radix_states[radix_idx]);
    }));
  }
  return progress;
}

InsertionOrderPreservingMap<std::string> PhysicalHashAggregate::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  auto& groups = grouped_aggregate_data.groups;
  auto& aggregates = grouped_aggregate_data.aggregates;
  result["Groups"] = absl::StrJoin(groups, "\n", ExpressionNameFormatter());
  result["Aggregates"] =
    absl::StrJoin(aggregates, "\n", AggregateNameFormatter());
  const bool counted = absl::c_all_of(groupings, [](const auto& grouping) {
    return grouping.Table().StoresHashOnly() && !grouping.Table().ReadsValues();
  });
  std::vector<const Expression*> not_returned;
  for (idx_t i = 0; i < groups.size(); i++) {
    if (counted || !grouped_aggregate_data.ReadsGroup(i)) {
      not_returned.push_back(groups[i].get());
    }
  }
  if (!not_returned.empty()) {
    result[counted ? "Counted Groups" : "Unread Groups"] =
      absl::StrJoin(not_returned, "\n", ExpressionNameFormatter());
  }
  for (auto& grouping : groupings) {
    grouping.Visit([&](const auto& table) { table.AddParams(result); });
  }
  if (top_groups) {
    result["Top Groups"] = top_groups->Way();
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
