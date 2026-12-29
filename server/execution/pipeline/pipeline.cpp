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

#include "server/execution/pipeline/pipeline.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <numeric>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "server/execution/aggregate/ungrouped_aggregate.hpp"
#include "server/execution/cte/cte.hpp"
#include "server/execution/cte/recursive.hpp"
#include "server/execution/explain/tree_renderer/text.hpp"
#include "server/execution/pipeline/broadcast_exchange.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/execution/pipeline/meta_pipeline.hpp"
#include "server/execution/pipeline/pipeline_event.hpp"
#include "server/execution/pipeline/pipeline_executor.hpp"
#include "server/execution/pipeline/progress_verifier.hpp"
#include "server/execution/pipeline/schedule.hpp"
#include "server/execution/result/collector.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/session/log_types.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

static std::shared_ptr<GlobalSourceState> ToSharedSourceState(
  std::unique_ptr<GlobalSourceState> state) {
  return std::shared_ptr<GlobalSourceState>(std::move(state));
}

PipelineTask::PipelineTask(Pipeline& pipeline_p, std::shared_ptr<Event> event_p)
  : ExecutorTask(pipeline_p.executor, std::move(event_p)),
    pipeline(pipeline_p) {
  auto sink = pipeline.GetSink();
  if (sink && sink->RequiredPartitionInfo().AnyRequired()) {
    // Account for every task before lazy executor construction can advance the
    // batch minimum.
    reserved_batch_index = pipeline.RegisterNewBatchIndex();
  }
}

TaskExecutionResult PipelineTask::ExecuteTask(TaskExecutionMode mode) {
  if (!pipeline_executor) {
    pipeline_executor = std::make_unique<PipelineExecutor>(
      pipeline.GetClientContext(), pipeline, reserved_batch_index);
  }

  pipeline_executor->SetTaskForInterrupts(shared_from_this());

  if (mode == TaskExecutionMode::PROCESS_PARTIAL) {
    auto res = pipeline_executor->Execute(TaskExecutionMode::PROCESS_PARTIAL);

    switch (res) {
      case PipelineExecuteResult::NOT_FINISHED:
        return TaskExecutionResult::TASK_NOT_FINISHED;
      case PipelineExecuteResult::INTERRUPTED:
        return TaskExecutionResult::TASK_BLOCKED;
      case PipelineExecuteResult::FINISHED:
        break;
    }
  } else {
    auto res = pipeline_executor->Execute(TaskExecutionMode::PROCESS_ALL);
    switch (res) {
      case PipelineExecuteResult::NOT_FINISHED:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Execute without limit should not return NOT_FINISHED"));
      case PipelineExecuteResult::INTERRUPTED:
        return TaskExecutionResult::TASK_BLOCKED;
      case PipelineExecuteResult::FINISHED:
        break;
    }
  }

  pipeline_executor.reset();
  event->FinishTask();
  return TaskExecutionResult::TASK_FINISHED;
}

Pipeline::Pipeline(Executor& executor_p)
  : executor(executor_p),
    ready(false),
    initialized(false),
    scheduled_threads(0),
    source(nullptr),
    sink(nullptr) {}

ClientContext& Pipeline::GetClientContext() { return executor.context; }

bool Pipeline::GetProgress(ProgressData& progress) {
  PipelineProgress detailed_progress;
  GetDetailedProgress(detailed_progress);
  progress = detailed_progress.pipeline;
  return progress.IsValid();
}

void Pipeline::GetDetailedProgress(PipelineProgress& progress) {
  D_ASSERT(source);
  idx_t source_cardinality =
    std::min<idx_t>(source->estimated_cardinality, 1ULL << 48ULL);
  if (source_cardinality < 1) {
    source_cardinality = 1;
  }
  if (!initialized) {
    progress.source.done = 0;
    progress.source.total = double(source_cardinality);
    progress.pipeline = progress.source;
    return;
  }
  auto& client = executor.context;

  auto state = GetSourceState();
  if (state) {
    progress.source = source->GetProgress(client, *state);
  } else {
    progress.source.done = 0;
    progress.source.total = double(source_cardinality);
  }
  progress.pipeline = progress.source;
  progress.pipeline.Normalize(double(source_cardinality));
  if (sink) {
    absl::MutexLock guard(sink->lock);
    if (sink->sink_state) {
      progress.pipeline =
        sink->GetSinkProgress(client, *sink->sink_state, progress.pipeline);
    }
  }
}

void Pipeline::ScheduleSequentialTask(std::shared_ptr<Event>& event) {
  std::vector<std::shared_ptr<Task>> tasks;
  tasks.push_back(std::make_unique<PipelineTask>(*this, event));
  scheduled_threads.store(1, std::memory_order_relaxed);
  event->SetTasks(std::move(tasks));
}

bool Pipeline::ReadsInOrder() const {
  return source->SourceOrder() == OrderPreservationType::FIXED_ORDER &&
         sink->ResultDependsOnOrder() &&
         !sink->RequiredPartitionInfo().RequiresBatchIndex();
}

bool Pipeline::SupportsParallelism() const {
  return sink->ParallelSink() && source->ParallelSource() &&
         absl::c_all_of(operators, [](const PhysicalOperator& op) {
           return op.ParallelOperator();
         });
}

bool Pipeline::TryGetMaxThreads(idx_t& max_threads) {
  if (!SupportsParallelism()) {
    return false;
  }
  auto source_state = GetSourceState();
  if (!source_state) {
    return false;
  }
  max_threads = ReadsInOrder() ? source_state->MaxThreadsInOrder()
                               : source_state->MaxThreads();

  for (auto& op_ref : operators) {
    auto& op = op_ref.get();
    absl::MutexLock guard(op.lock);
    if (op.op_state) {
      max_threads =
        std::min<idx_t>(max_threads, op.op_state->MaxThreads(max_threads));
    }
  }

  auto active_threads = TaskScheduler::QueryThreads(executor.context);
  if (max_threads > active_threads) {
    max_threads = active_threads;
  }
  if (sink) {
    absl::MutexLock guard(sink->lock);
    if (sink->sink_state) {
      max_threads = sink->sink_state->MaxThreads(max_threads);
    }
  }
  if (max_threads > active_threads) {
    max_threads = active_threads;
  }

  return true;
}

bool Pipeline::ScheduleParallel(std::shared_ptr<Event>& event) {
  idx_t max_threads;

  if (!TryGetMaxThreads(max_threads)) {
    return false;
  }

  // Handle partition requirements specific to scheduling
  auto partition_info = sink->RequiredPartitionInfo();
  if (partition_info.batch_index) {
    if (!source->SupportsPartitioning(partition_info)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Attempting to schedule a pipeline where the sink requires "
                "batch index but source does not support it"));
    }
  }

  return LaunchScanTasks(event, max_threads);
}

idx_t Pipeline::GetMaxThreads() {
  idx_t max_threads;

  if (!TryGetMaxThreads(max_threads)) {
    return 1;  // Fallback for unsupported parallelism
  }

  return max_threads;
}

optional_idx Pipeline::GetScheduledThreads() const {
  const auto threads = scheduled_threads.load(std::memory_order_relaxed);
  return threads == 0 ? optional_idx() : optional_idx(threads);
}

bool Pipeline::IsOrderDependent() const {
  if (source) {
    auto source_order = source->SourceOrder();
    if (source_order == OrderPreservationType::FIXED_ORDER) {
      return true;
    }
    if (source_order == OrderPreservationType::NO_ORDER) {
      return false;
    }
  }
  for (auto& op_ref : operators) {
    auto& op = op_ref.get();
    if (op.OperatorOrder() == OrderPreservationType::NO_ORDER) {
      return false;
    }
    if (op.OperatorOrder() == OrderPreservationType::FIXED_ORDER) {
      return true;
    }
  }
  if (!Settings::Get<PreserveInsertionOrderSetting>(executor.context)) {
    return false;
  }
  if (sink && sink->SinkOrderDependent()) {
    return true;
  }
  return false;
}

OperatorPartitionInfo Pipeline::SourcePartitionInfo() const {
  auto result = sink ? sink->RequiredPartitionInfo()
                     : OperatorPartitionInfo::NoPartitionInfo();
  result.order_dependent =
    !(sink && SupportsParallelism()) && IsOrderDependent();
  return result;
}

void Pipeline::SetExternalInput(
  std::span<const std::reference_wrapper<Pipeline>> producer_pipelines) {
  D_ASSERT(!producer_pipelines.empty());
  input_mode = PipelineInputMode::EXTERNAL_INPUT;
  external_input_producers.clear();
  external_input_producers.reserve(producer_pipelines.size());
  for (auto& producer : producer_pipelines) {
    external_input_producers.emplace_back(producer.get().shared_from_this());
  }
  absl::MutexLock guard(external_input_lock);
  external_input_event.reset();
  external_input_event_state = ExternalInputEventState::EXTERNAL_INPUT_UNSET;
}

void Pipeline::ClearExternalInput() {
  D_ASSERT(IsExternalInput());
  input_mode = PipelineInputMode::SCHEDULED_SOURCE;
  external_input_producers.clear();
  absl::MutexLock guard(external_input_lock);
  external_input_event.reset();
  external_input_event_state = ExternalInputEventState::EXTERNAL_INPUT_UNSET;
}

bool Pipeline::HasExternalInputProducer(const Pipeline& pipeline) const {
  for (auto& producer_ref : external_input_producers) {
    auto producer = producer_ref.lock();
    D_ASSERT(producer);
    if (RefersToSameObject(*producer, pipeline)) {
      return true;
    }
  }
  return false;
}

bool Pipeline::CanUseExternalInput(
  const OperatorPartitionInfo& source_partition_info) const {
  if (!sink || !sink->ParallelSink() || sink->SinkOrderDependent()) {
    return false;
  }
  if (sink->GetExternalInputSupport() !=
      PipelineExternalInputSupport::SUPPORTED) {
    return false;
  }
  auto required_partition_info = sink->RequiredPartitionInfo();
  if (required_partition_info.RequiresPartitionColumns()) {
    return false;
  }
  if (required_partition_info.RequiresBatchIndex() && base_batch_index != 0) {
    // Later ordered sink pipelines rely on pipeline dependencies to sequence
    // their batch ranges.
    return false;
  }
  if (required_partition_info.RequiresBatchIndex() &&
      !source_partition_info.RequiresBatchIndex()) {
    return false;
  }
  for (auto& op_ref : operators) {
    auto& op = op_ref.get();
    if (op.GetExternalInputSupport() !=
        PipelineExternalInputSupport::SUPPORTED) {
      return false;
    }
    if (!op.ParallelOperator()) {
      return false;
    }
    if (op.OperatorOrder() == OrderPreservationType::FIXED_ORDER) {
      return false;
    }
  }
  return true;
}

PipelineExternalInputCost Pipeline::GetExternalInputCost() const {
  if (sink && sink->GetExternalInputCost() ==
                PipelineExternalInputCost::SERIALIZED_FANOUT) {
    return PipelineExternalInputCost::SERIALIZED_FANOUT;
  }
  for (auto& op_ref : operators) {
    if (op_ref.get().GetExternalInputCost() ==
        PipelineExternalInputCost::SERIALIZED_FANOUT) {
      return PipelineExternalInputCost::SERIALIZED_FANOUT;
    }
  }
  return PipelineExternalInputCost::PIPELINED;
}

bool Pipeline::CanStopSourceEarly() const {
  // Used by CTE fanout selection to keep streaming only when the consumer may
  // finish early.
  if (sink && sink->GetSourceConsumption() ==
                PipelineSourceConsumption::MAY_STOP_EARLY) {
    return true;
  }
  for (auto& op_ref : operators) {
    if (op_ref.get().GetSourceConsumption() ==
        PipelineSourceConsumption::MAY_STOP_EARLY) {
      return true;
    }
  }
  return false;
}

void Pipeline::Schedule(std::shared_ptr<Event>& event) {
  D_ASSERT(ready);
  D_ASSERT(sink);
  if (IsExternalInput()) {
    ScheduleExternalInputEvent(event);
    return;
  }
  Reset();
  if (!ScheduleParallel(event)) {
    // could not parallelize this pipeline: push a sequential task instead
    ScheduleSequentialTask(event);
  }
}

bool Pipeline::LaunchScanTasks(std::shared_ptr<Event>& event,
                               idx_t max_threads) {
  // split the scan up into parts and schedule the parts
  if (max_threads <= 1) {
    // too small to parallelize
    return false;
  }

  // launch a task for every thread
  std::vector<std::shared_ptr<Task>> tasks;
  for (idx_t i = 0; i < max_threads; i++) {
    tasks.push_back(std::make_unique<PipelineTask>(*this, event));
  }
  scheduled_threads.store(max_threads, std::memory_order_relaxed);
  event->SetTasks(std::move(tasks));
  return true;
}

void Pipeline::ResetSink() {
  if (sink) {
    if (!sink->IsSink()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Sink of pipeline does not have IsSink set"));
    }
    absl::MutexLock guard(sink->lock);
    if (!sink->sink_state) {
      sink->sink_state = sink->GetGlobalSinkState(GetClientContext());
    }
  }
}

void Pipeline::ResetSinkForReschedule(idx_t thread_count) {
  if (!sink) {
    return;
  }
  if (!sink->IsSink()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Sink of pipeline does not have IsSink set"));
  }
  NotifyProgressReset();
  absl::MutexLock guard(sink->lock);
  auto& client = GetClientContext();
  const auto allow_reuse = !SDB_FAILURE_ARMED("disable_caching_operators");
  if (allow_reuse && sink->sink_state && sink->sink_state->SupportsReuse()) {
    sink->sink_state->ResetForThreads(client, thread_count);
    return;
  }
  sink->sink_state = sink->GetGlobalSinkState(client);
}

void Pipeline::PrepareFinalize() {
  if (sink) {
    if (!sink->IsSink()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Sink of pipeline does not have IsSink set"));
    }
    absl::MutexLock guard(sink->lock);
    if (!sink->sink_state) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Sink of pipeline does not have sink state"));
    }
    sink->PrepareFinalize(GetClientContext(), *sink->sink_state);
  }
}

void Pipeline::ResetSinkAndOperators() {
  ResetSink();
  InitializeOperatorState();
}

void Pipeline::InitializeOperatorState() {
  for (auto& op_ref : operators) {
    auto& op = op_ref.get();
    absl::MutexLock guard(op.lock);
    if (!op.op_state) {
      op.op_state = op.GetGlobalOperatorState(GetClientContext());
    }
  }
}

void Pipeline::Reset() {
  ResetSinkAndOperators();
  ResetSource(false);
  initialized = true;
}

void Pipeline::InvalidateOperatorStateForReschedule(ClientContext& client,
                                                    PhysicalOperator& op) {
  absl::MutexLock guard(op.lock);
  if (op.op_state && !SDB_FAILURE_ARMED("disable_caching_operators") &&
      op.ResetGlobalOperatorState(client, *op.op_state)) {
    return;
  }
  op.op_state.reset();
}

void Pipeline::ResetSourceForReschedule() {
  NotifyProgressReset();
  auto& client = GetClientContext();
  const auto allow_reuse = !SDB_FAILURE_ARMED("disable_caching_operators");
  if (source && !source->IsSource()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Source of pipeline does not have IsSource set"));
  }
  auto source_state = GetSourceState();
  const auto partition_info = SourcePartitionInfo();
  if (allow_reuse && source_state && source_state->SupportsReuse()) {
    source_state->Reset(client);
  } else {
    SetSourceState(ToSharedSourceState(
      source->GetGlobalSourceState(client, partition_info)));
  }
  if (partition_info.AnyRequired()) {
    ResetBatchIndexes();
  }
  initialized = true;
}

void Pipeline::NotifyProgressReset() {
  auto progress_verifier = executor.GetProgressVerifier();
  if (progress_verifier) {
    progress_verifier->OnReset(*this);
  }
}

void Pipeline::ResetSource(bool force) {
  if (source && !source->IsSource()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Source of pipeline does not have IsSource set"));
  }
  auto source_state = GetSourceState();
  if (force || !source_state) {
    NotifyProgressReset();
    SetSourceState(ToSharedSourceState(
      source->GetGlobalSourceState(GetClientContext(), SourcePartitionInfo())));
  }
}

void Pipeline::PrepareExternalInput() {
  if (!IsExternalInput()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("PrepareExternalInput called for a pipeline that "
                            "is not externally fed"));
  }
  if (initialized) {
    return;
  }
  absl::MutexLock guard(external_input_lock);
  if (initialized) {
    return;
  }
  ResetSinkAndOperators();
  initialized = true;
}

std::shared_ptr<GlobalSourceState> Pipeline::GetSourceState() {
  const absl::ReaderMutexLock guard(&source_state_lock);
  return source_state;
}

void Pipeline::SetSourceState(std::shared_ptr<GlobalSourceState> state) {
  {
    absl::MutexLock guard(source_state_lock);
    std::swap(source_state, state);
  }
}

void Pipeline::FinishSourceAndPreventBlocking(ClientContext& context) {
  if (IsExternalInput() || !source) {
    return;
  }
  auto source_state = GetSourceState();
  if (!source_state) {
    return;
  }
  source->SourceFinished(context, *source_state);
  source_state->StopBlocking();
}

void Pipeline::StopClaiming(idx_t last_batch) {
  if (IsExternalInput() ||
      last_batch >= base_batch_index + PipelineBuildState::BATCH_INCREMENT) {
    return;
  }
  if (const auto state = GetSourceState()) {
    state->enough_rows.store(true, std::memory_order_relaxed);
  }
}

void Pipeline::PreventSourceBlocking() {
  if (const auto source_state = GetSourceState()) {
    source_state->StopBlocking();
  }
}

void Pipeline::PreventSinkBlocking() {
  auto sink = GetSink();
  if (!sink) {
    return;
  }
  absl::ReaderMutexLock sink_guard(sink->lock);
  if (sink->sink_state) {
    sink->sink_state->StopBlocking();
  }
}

void Pipeline::PreventBlocking() {
  PreventSourceBlocking();
  PreventSinkBlocking();
}

void Pipeline::SetExternalInputEvent(const std::shared_ptr<Event>& event) {
  if (!IsExternalInput()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("SetExternalInputEvent called for a pipeline that "
                            "is not externally fed"));
  }
  if (!event) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("SetExternalInputEvent called with a null event"));
  }
  absl::MutexLock guard(external_input_lock);
  auto existing_event = external_input_event.lock();
  if (existing_event && existing_event.get() != event.get()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("External input pipeline event was registered more than once"));
  }
  external_input_event = event;
  external_input_event_state =
    ExternalInputEventState::EXTERNAL_INPUT_REGISTERED;
}

void Pipeline::ScheduleExternalInputEvent(std::shared_ptr<Event> event) {
  std::shared_ptr<Event> event_to_finish;
  {
    absl::MutexLock guard(external_input_lock);
    if (!IsExternalInput()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("ScheduleExternalInputEvent called for a "
                              "pipeline that is not externally fed"));
    }
    if (!event) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("ScheduleExternalInputEvent called with a null event"));
    }
    auto existing_event = external_input_event.lock();
    if (existing_event && existing_event.get() != event.get()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("External input pipeline event was registered more than once"));
    }
    external_input_event = event;
    switch (external_input_event_state) {
      case ExternalInputEventState::EXTERNAL_INPUT_COMPLETED_BEFORE_SCHEDULE:
        external_input_event_state =
          ExternalInputEventState::EXTERNAL_INPUT_COMPLETED;
        event_to_finish = std::move(event);
        break;
      case ExternalInputEventState::EXTERNAL_INPUT_COMPLETED:
        event_to_finish = std::move(event);
        break;
      case ExternalInputEventState::EXTERNAL_INPUT_UNSET:
      case ExternalInputEventState::EXTERNAL_INPUT_REGISTERED:
      case ExternalInputEventState::EXTERNAL_INPUT_EVENT_SCHEDULED:
        external_input_event_state =
          ExternalInputEventState::EXTERNAL_INPUT_EVENT_SCHEDULED;
        break;
    }
  }
  if (event_to_finish && !event_to_finish->IsFinished()) {
    event_to_finish->Finish();
  }
}

void Pipeline::CompleteExternalInput() {
  std::shared_ptr<Event> event;
  {
    absl::MutexLock guard(external_input_lock);
    if (!IsExternalInput()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("CompleteExternalInput called for a pipeline "
                              "that is not externally fed"));
    }
    if (external_input_event_state ==
          ExternalInputEventState::EXTERNAL_INPUT_COMPLETED ||
        external_input_event_state ==
          ExternalInputEventState::EXTERNAL_INPUT_COMPLETED_BEFORE_SCHEDULE) {
      return;
    }
    event = external_input_event.lock();
    if (!event) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Completing external input pipeline before its event was scheduled"));
    }
    if (external_input_event_state ==
        ExternalInputEventState::EXTERNAL_INPUT_REGISTERED) {
      external_input_event_state =
        ExternalInputEventState::EXTERNAL_INPUT_COMPLETED_BEFORE_SCHEDULE;
      return;
    }
    D_ASSERT(external_input_event_state ==
             ExternalInputEventState::EXTERNAL_INPUT_EVENT_SCHEDULED);
    external_input_event_state =
      ExternalInputEventState::EXTERNAL_INPUT_COMPLETED;
  }
  if (!event->IsFinished()) {
    event->Finish();
  }
}

void Pipeline::Ready() {
  if (ready) {
    return;
  }
  ready = true;
  absl::c_reverse(operators);
}

void Pipeline::AddDependency(std::shared_ptr<Pipeline>& pipeline) {
  D_ASSERT(pipeline);
  dependencies.push_back(std::weak_ptr<Pipeline>(pipeline));
  pipeline->parents.push_back(std::weak_ptr<Pipeline>(shared_from_this()));
}

void Pipeline::RemoveDependency(const std::shared_ptr<Pipeline>& pipeline) {
  D_ASSERT(pipeline);
  bool found_dependency = false;
  for (auto entry = dependencies.begin(); entry != dependencies.end();
       entry++) {
    auto dependency = entry->lock();
    D_ASSERT(dependency);
    if (RefersToSameObject(*dependency, *pipeline)) {
      dependencies.erase(entry);
      found_dependency = true;
      break;
    }
  }
  if (!found_dependency) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Attempted to remove a missing pipeline dependency"));
  }
  for (auto entry = pipeline->parents.begin(); entry != pipeline->parents.end();
       entry++) {
    auto parent = entry->lock();
    D_ASSERT(parent);
    if (RefersToSameObject(*parent, *this)) {
      pipeline->parents.erase(entry);
      return;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Pipeline dependency had no matching parent"));
}

void Pipeline::AddDataflowDependency(std::shared_ptr<Pipeline>& pipeline) {
  D_ASSERT(pipeline);
  dataflow_dependencies.push_back(std::weak_ptr<Pipeline>(pipeline));
  pipeline->parents.push_back(std::weak_ptr<Pipeline>(shared_from_this()));
}

void Pipeline::RemoveDataflowDependency(
  const std::shared_ptr<Pipeline>& pipeline) {
  D_ASSERT(pipeline);
  bool found_dependency = false;
  for (auto entry = dataflow_dependencies.begin();
       entry != dataflow_dependencies.end(); entry++) {
    auto dependency = entry->lock();
    D_ASSERT(dependency);
    if (RefersToSameObject(*dependency, *pipeline)) {
      dataflow_dependencies.erase(entry);
      found_dependency = true;
      break;
    }
  }
  if (!found_dependency) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Attempted to remove a missing pipeline dataflow dependency"));
  }
  for (auto entry = pipeline->parents.begin(); entry != pipeline->parents.end();
       entry++) {
    auto parent = entry->lock();
    D_ASSERT(parent);
    if (RefersToSameObject(*parent, *this)) {
      pipeline->parents.erase(entry);
      return;
    }
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Pipeline dataflow dependency had no matching parent"));
}

std::vector<std::weak_ptr<Pipeline>> Pipeline::GetDependencies() const {
  return dependencies;
}

PipelineDependency::PipelineDependency(Pipeline& pipeline_p,
                                       PipelineDependencyType type_p)
  : pipeline(pipeline_p.shared_from_this()), type(type_p) {}

void Pipeline::AddIntraDependency(Pipeline& dependency,
                                  PipelineDependencyType type) {
  intra_dependencies.emplace_back(dependency, type);
}

bool Pipeline::RemoveOptionalIntraDependency(const Pipeline& dependency) {
  for (auto it = intra_dependencies.begin(); it != intra_dependencies.end();
       it++) {
    if (it->type != PipelineDependencyType::OPTIONAL_DEPENDENCY) {
      continue;
    }
    auto dep = it->pipeline.lock();
    if (dep && RefersToSameObject(*dep, dependency)) {
      intra_dependencies.erase(it);
      return true;
    }
  }
  return false;
}

void Pipeline::InheritDependencies(const Pipeline& other) {
  dependencies = other.dependencies;
  intra_dependencies = other.intra_dependencies;
}

std::vector<std::shared_ptr<Pipeline>> Pipeline::GetAllDependencies() const {
  std::vector<std::shared_ptr<Pipeline>> result;
  for (auto& intra_dependency : intra_dependencies) {
    auto dep = intra_dependency.pipeline.lock();
    if (dep) {
      result.push_back(std::move(dep));
    }
  }
  for (auto& weak_dep : dependencies) {
    auto dep = weak_dep.lock();
    if (dep) {
      result.push_back(std::move(dep));
    }
  }
  return result;
}

std::string Pipeline::ToString() const {
  TextTreeRenderer renderer;
  return renderer.ToString(*this);
}

void Pipeline::Print() const { Printer::Print(ToString()); }

std::vector<std::reference_wrapper<PhysicalOperator>> Pipeline::GetOperators() {
  std::vector<std::reference_wrapper<PhysicalOperator>> result;
  D_ASSERT(source);
  result.push_back(*source);
  for (auto& op : operators) {
    result.push_back(op.get());
  }
  if (sink) {
    result.push_back(*sink);
  }
  return result;
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
Pipeline::GetOperators() const {
  std::vector<std::reference_wrapper<const PhysicalOperator>> result;
  D_ASSERT(source);
  result.push_back(*source);
  for (auto& op : operators) {
    result.push_back(op.get());
  }
  if (sink) {
    result.push_back(*sink);
  }
  return result;
}

const std::vector<std::reference_wrapper<PhysicalOperator>>&
Pipeline::GetIntermediateOperators() const {
  return operators;
}

void Pipeline::ClearSource() {
  std::shared_ptr<GlobalSourceState> state;
  {
    absl::MutexLock source_guard(source_state_lock);
    std::swap(source_state, state);
  }
  state.reset();
  ResetBatchIndexes();
}

void Pipeline::ResetBatchIndexes() {
  absl::MutexLock batch_guard(batch_lock);
  batch_indexes.clear();
}

idx_t Pipeline::RegisterNewBatchIndex() {
  absl::MutexLock l(batch_lock);
  idx_t minimum =
    batch_indexes.empty() ? base_batch_index : *batch_indexes.begin();
  batch_indexes.insert(minimum);
  return minimum;
}

idx_t Pipeline::UpdateBatchIndex(idx_t old_index, idx_t new_index) {
  absl::MutexLock l(batch_lock);
  if (new_index < *batch_indexes.begin()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Processing batch index ", new_index,
              ", but previous min batch index was ", *batch_indexes.begin()));
  }
  auto entry = batch_indexes.find(old_index);
  if (entry == batch_indexes.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Batch index ", old_index,
                            " was not found in set of active batch indexes"));
  }
  batch_indexes.erase(entry);
  batch_indexes.insert(new_index);
  return *batch_indexes.begin();
}
//===--------------------------------------------------------------------===//
// Pipeline Build State
//===--------------------------------------------------------------------===//
struct PipelineExternalInputCandidate {
  enum class InputMode : uint8_t {
    MATERIALIZED_COST,
    EXTERNAL_INPUT,
    MATERIALIZED_CYCLE,
  };

  PipelineExternalInputCandidate(Pipeline& pipeline_p,
                                 PhysicalOperator& materialized_source_p,
                                 PhysicalOperator& external_source_p,
                                 std::shared_ptr<Pipeline> cte_dependency_p,
                                 PhysicalCTE& cte_p, idx_t consumer_idx_p)
    : pipeline(pipeline_p),
      materialized_source(materialized_source_p),
      external_source(external_source_p),
      cte_dependency(std::move(cte_dependency_p)),
      cte(cte_p),
      consumer_idx(consumer_idx_p),
      has_blocking_dependencies(pipeline_p.GetDependencies().size() > 1),
      input_cost(pipeline_p.GetExternalInputCost()) {}

  std::reference_wrapper<Pipeline> pipeline;
  std::reference_wrapper<PhysicalOperator> materialized_source;
  std::reference_wrapper<PhysicalOperator> external_source;
  std::shared_ptr<Pipeline> cte_dependency;
  std::reference_wrapper<PhysicalCTE> cte;
  idx_t consumer_idx;
  idx_t selection_idx = DConstants::INVALID_INDEX;
  bool has_blocking_dependencies;
  PipelineExternalInputCost input_cost;
  InputMode input_mode = InputMode::MATERIALIZED_COST;

  bool UsesExternalInput() const {
    return input_mode == InputMode::EXTERNAL_INPUT;
  }
};

struct CTEPipelineSelection {
  CTEPipelineSelection(PhysicalCTE& cte_p, Pipeline& pipeline_p,
                       std::shared_ptr<Pipeline> cte_dependency_p,
                       bool dependency_added_p)
    : cte(cte_p),
      pipeline(pipeline_p),
      cte_dependency(std::move(cte_dependency_p)),
      fallback_dependency_added(dependency_added_p),
      fallback_dependency_active(dependency_added_p) {}

  std::reference_wrapper<PhysicalCTE> cte;
  std::reference_wrapper<Pipeline> pipeline;
  std::shared_ptr<Pipeline> cte_dependency;
  idx_t candidate_count = 0;
  idx_t serialized_fanout_candidate_count = 0;
  idx_t direct_candidate_count = 0;
  idx_t estimated_materialization_size = 0;
  bool fallback_dependency_added;
  bool fallback_dependency_active;
  bool stream_serialized_candidates = false;
};

struct PipelineBufferedConsumerRecord {
  PipelineBufferedConsumerRecord(Pipeline& pipeline_p,
                                 PhysicalOperator& materialized_source_p,
                                 std::shared_ptr<Pipeline> cte_dependency_p,
                                 PhysicalCTE& cte_p, idx_t consumer_idx_p)
    : pipeline(pipeline_p),
      materialized_source(materialized_source_p),
      cte_dependency(std::move(cte_dependency_p)),
      cte(cte_p),
      consumer_idx(consumer_idx_p) {}

  std::reference_wrapper<Pipeline> pipeline;
  std::reference_wrapper<PhysicalOperator> materialized_source;
  std::shared_ptr<Pipeline> cte_dependency;
  std::reference_wrapper<PhysicalCTE> cte;
  idx_t consumer_idx;
  bool demoted = false;
};

class PipelineBuildStateData {
 public:
  std::vector<PipelineExternalInputCandidate> external_input_candidates;
  std::vector<CTEPipelineSelection> cte_selections;
  reference_map_t<PhysicalCTE, idx_t> cte_selection_map;
  std::vector<PipelineBufferedConsumerRecord> buffered_consumers;
};

struct RemovedOptionalPipelineDependency {
  RemovedOptionalPipelineDependency(Pipeline& pipeline_p,
                                    Pipeline& dependency_p)
    : pipeline(pipeline_p), dependency(dependency_p) {}

  std::reference_wrapper<Pipeline> pipeline;
  std::reference_wrapper<Pipeline> dependency;
};

static bool RemoveOptionalDependencyInCycle(
  const PipelineSchedule& schedule, std::span<const PipelineScheduleEdge> cycle,
  std::vector<RemovedOptionalPipelineDependency>& removed_dependencies) {
  for (auto& edge : cycle) {
    auto& pipeline_stage = schedule.stages[edge.dependent];
    auto& dependency_stage = schedule.stages[edge.dependency];
    if (pipeline_stage.type != PipelineScheduleStageType::EXECUTE ||
        dependency_stage.type != PipelineScheduleStageType::EXECUTE) {
      continue;
    }
    if (MetaPipeline::RemoveOptionalDependency(*pipeline_stage.pipeline,
                                               *dependency_stage.pipeline)) {
      removed_dependencies.emplace_back(*pipeline_stage.pipeline,
                                        *dependency_stage.pipeline);
      return true;
    }
  }
  return false;
}

static void RestoreOptionalDependencies(
  std::vector<RemovedOptionalPipelineDependency>& dependencies) {
  for (auto& dependency : dependencies) {
    MetaPipeline::AddOptionalDependency(dependency.pipeline,
                                        dependency.dependency);
  }
  dependencies.clear();
}

static idx_t EstimateMaterializationSize(const PhysicalCTE& cte) {
  D_ASSERT(!cte.children.empty());
  auto& producer = cte.children[0].get();
  idx_t row_width = 0;
  for (auto& type : producer.GetTypes()) {
    row_width = std::saturating_add(
      row_width, std::max<idx_t>(GetTypeIdSize(type.InternalType()), 1));
  }
  return std::saturating_mul(producer.estimated_cardinality, row_width);
}

static void SelectExternalInputCandidates(PipelineBuildStateData& data) {
  for (auto& candidate : data.external_input_candidates) {
    auto selection_entry = data.cte_selection_map.find(candidate.cte.get());
    D_ASSERT(selection_entry != data.cte_selection_map.end());
    candidate.selection_idx = selection_entry->second;
    auto& selection = data.cte_selections[candidate.selection_idx];
    selection.candidate_count++;
    if (candidate.input_cost == PipelineExternalInputCost::SERIALIZED_FANOUT) {
      selection.serialized_fanout_candidate_count++;
    }
  }

  std::vector<idx_t> fanout_selections;
  for (idx_t selection_idx = 0; selection_idx < data.cte_selections.size();
       selection_idx++) {
    auto& selection = data.cte_selections[selection_idx];
    auto& cte = selection.cte.get();
    D_ASSERT(cte.exchange);
    auto consumer_summary = cte.exchange->GetConsumerSummary();
    D_ASSERT(consumer_summary.unresolved == selection.candidate_count);
    if (selection.serialized_fanout_candidate_count == 0) {
      continue;
    }
    // An existing materialized consumer already makes the materialization cost
    // unavoidable.
    if (consumer_summary.materialized > 0) {
      continue;
    }
    // A single consumer cannot introduce serialized fanout.
    if (selection.candidate_count == 1 &&
        consumer_summary.ExchangeConsumerCount() == 0) {
      selection.stream_serialized_candidates = true;
      continue;
    }
    selection.estimated_materialization_size = EstimateMaterializationSize(cte);
    fanout_selections.push_back(selection_idx);
  }

  // Direct fanout trades materialization memory for serialized pushes into
  // every consumer. Keep small fanouts materialized, and stream the largest
  // CTEs when materializing all eligible inputs would consume too much memory.
  auto& context =
    data.external_input_candidates[0].pipeline.get().GetClientContext();
  auto materialization_budget =
    BufferManager::GetBufferManager(context).GetOperatorMemoryLimit() / 2;
  absl::c_sort(fanout_selections, [&](idx_t left, idx_t right) {
    return data.cte_selections[left].estimated_materialization_size <
           data.cte_selections[right].estimated_materialization_size;
  });
  idx_t materialization_size = 0;
  for (auto selection_idx : fanout_selections) {
    auto& selection = data.cte_selections[selection_idx];
    if (selection.estimated_materialization_size <=
        materialization_budget - materialization_size) {
      materialization_size += selection.estimated_materialization_size;
    } else {
      selection.stream_serialized_candidates = true;
    }
  }

  for (auto& candidate : data.external_input_candidates) {
    auto& selection = data.cte_selections[candidate.selection_idx];
    if (candidate.input_cost == PipelineExternalInputCost::PIPELINED ||
        selection.stream_serialized_candidates) {
      candidate.input_mode =
        PipelineExternalInputCandidate::InputMode::EXTERNAL_INPUT;
    }
  }
}

static optional_ptr<PipelineExternalInputCandidate>
FindExternalInputCandidateInCycle(PipelineBuildStateData& data,
                                  std::span<const PipelineScheduleEdge> cycle) {
  reference_set_t<const Pipeline> cycle_consumers;
  for (auto& edge : cycle) {
    if (edge.external_input_consumer) {
      cycle_consumers.insert(*edge.external_input_consumer);
    }
  }
  optional_ptr<PipelineExternalInputCandidate> result;
  for (auto& candidate : data.external_input_candidates) {
    if (!candidate.UsesExternalInput()) {
      continue;
    }
    if (cycle_consumers.find(candidate.pipeline.get()) ==
        cycle_consumers.end()) {
      continue;
    }
    if (candidate.has_blocking_dependencies) {
      return candidate;
    }
    result = candidate;
  }
  return result;
}

PipelineBuildState::PipelineBuildState()
  : data(std::make_unique<PipelineBuildStateData>()) {}

PipelineBuildState::~PipelineBuildState() = default;

void PipelineBuildState::SetPipelineSource(Pipeline& pipeline,
                                           PhysicalOperator& op) {
  pipeline.source = &op;
}

void PipelineBuildState::SetPipelineSink(Pipeline& pipeline,
                                         optional_ptr<PhysicalOperator> op,
                                         idx_t sink_pipeline_count) {
  pipeline.sink = op;
  // set the base batch index of this pipeline based on how many other pipelines
  // have this node as their sink
  pipeline.base_batch_index = BATCH_INCREMENT * sink_pipeline_count;
}

void PipelineBuildState::AddPipelineOperator(Pipeline& pipeline,
                                             PhysicalOperator& op) {
  pipeline.operators.push_back(op);
}

optional_ptr<PhysicalOperator> PipelineBuildState::GetPipelineSink(
  Pipeline& pipeline) {
  return pipeline.sink;
}

void PipelineBuildState::SetPipelineOperators(
  Pipeline& pipeline,
  std::vector<std::reference_wrapper<PhysicalOperator>> operators) {
  pipeline.operators = std::move(operators);
}

std::shared_ptr<Pipeline> PipelineBuildState::CreateChildPipeline(
  Executor& executor, Pipeline& pipeline, PhysicalOperator& op) {
  return executor.CreateChildPipeline(pipeline, op);
}

std::vector<std::reference_wrapper<PhysicalOperator>>
PipelineBuildState::GetPipelineOperators(Pipeline& pipeline) {
  return pipeline.operators;
}

void PipelineBuildState::AddExternalInputCandidate(
  Pipeline& pipeline, PhysicalOperator& materialized_source,
  PhysicalOperator& external_source, std::shared_ptr<Pipeline> cte_dependency,
  PhysicalCTE& cte, idx_t consumer_idx) {
  data->external_input_candidates.emplace_back(
    pipeline, materialized_source, external_source, std::move(cte_dependency),
    cte, consumer_idx);
}

void PipelineBuildState::AddBufferedConsumer(
  Pipeline& pipeline, PhysicalOperator& materialized_source,
  std::shared_ptr<Pipeline> cte_dependency, PhysicalCTE& cte,
  idx_t consumer_idx) {
  data->buffered_consumers.emplace_back(pipeline, materialized_source,
                                        std::move(cte_dependency), cte,
                                        consumer_idx);
}

static std::vector<std::reference_wrapper<PipelineBufferedConsumerRecord>>
FindBufferedConsumersBehindProducer(PipelineBuildStateData& data,
                                    const PipelineSchedule& schedule) {
  auto starts_after_producer = [&](const PipelineBufferedConsumerRecord& record,
                                   idx_t execute_stage) {
    std::vector<bool> visited(schedule.stages.size(), false);
    std::vector<idx_t> pending{execute_stage};
    visited[execute_stage] = true;
    while (!pending.empty()) {
      auto& stage = schedule.stages[pending.back()];
      pending.pop_back();
      for (auto dependency : stage.dependencies) {
        auto& target = schedule.stages[dependency];
        const bool waits_for_rows =
          target.type == PipelineScheduleStageType::EXECUTE;
        if (waits_for_rows &&
            stage.type == PipelineScheduleStageType::EXECUTE &&
            !stage.pipeline->IsExternalInput()) {
          continue;
        }
        const auto sink = target.pipeline->GetSink();
        if (waits_for_rows && sink &&
            RefersToSameObject(*sink, record.cte.get())) {
          return true;
        }
        if (!visited[dependency]) {
          visited[dependency] = true;
          pending.push_back(dependency);
        }
      }
    }
    return false;
  };
  std::vector<std::reference_wrapper<PipelineBufferedConsumerRecord>> result;
  for (auto& record : data.buffered_consumers) {
    if (record.demoted) {
      continue;
    }
    for (idx_t stage_idx = 0; stage_idx < schedule.stages.size(); stage_idx++) {
      auto& stage = schedule.stages[stage_idx];
      if (stage.type == PipelineScheduleStageType::EXECUTE &&
          RefersToSameObject(*stage.pipeline, record.pipeline.get()) &&
          starts_after_producer(record, stage_idx)) {
        result.push_back(record);
        break;
      }
    }
  }
  return result;
}

static optional_ptr<PipelineBufferedConsumerRecord>
FindExchangeStarvedBufferedConsumer(
  PipelineBuildStateData& data, const PipelineSchedule& schedule,
  std::vector<std::pair<std::reference_wrapper<Pipeline>,
                        std::reference_wrapper<Pipeline>>>&
    optional_candidates) {
  struct ExchangeLiveness {
    std::vector<std::reference_wrapper<PipelineBufferedConsumerRecord>> records;
    bool has_direct = false;
    bool live = false;
    bool finishes = false;
  };
  reference_map_t<PhysicalCTE, ExchangeLiveness> exchanges;
  for (auto& record : data.buffered_consumers) {
    if (!record.demoted) {
      exchanges[record.cte.get()].records.push_back(record);
    }
  }
  if (exchanges.empty()) {
    return nullptr;
  }
  for (auto& entry : exchanges) {
    auto& cte = entry.first.get();
    D_ASSERT(cte.exchange);
    entry.second.has_direct = cte.exchange->GetConsumerSummary().direct > 0;
  }
  for (auto& candidate : data.external_input_candidates) {
    if (!candidate.UsesExternalInput()) {
      continue;
    }
    auto entry = exchanges.find(candidate.cte.get());
    if (entry != exchanges.end()) {
      entry->second.has_direct = true;
    }
  }

  auto stage_count = schedule.stages.size();
  auto producing_exchange =
    [&](const PipelineScheduleStage& stage) -> optional_ptr<ExchangeLiveness> {
    auto sink = stage.pipeline->GetSink();
    if (!sink || sink->type != PhysicalOperatorType::CTE) {
      return nullptr;
    }
    auto entry = exchanges.find(downCast<PhysicalCTE>(*sink));
    if (entry == exchanges.end()) {
      return nullptr;
    }
    return &entry->second;
  };
  auto is_own_producer_eof = [&](const PipelineScheduleStage& stage,
                                 idx_t dependency) {
    if (stage.type != PipelineScheduleStageType::EXECUTE) {
      return false;
    }
    auto& target = schedule.stages[dependency];
    if (target.type != PipelineScheduleStageType::FINISH) {
      return false;
    }
    for (auto& dataflow : stage.pipeline->GetDataflowDependencies()) {
      auto producer = dataflow.lock();
      if (producer && RefersToSameObject(*producer, *target.pipeline)) {
        return true;
      }
    }
    return false;
  };
  reference_map_t<Pipeline, idx_t> execute_stages;
  std::vector<optional_ptr<ExchangeLiveness>> stage_producing_exchange(
    stage_count, nullptr);
  std::vector<std::pair<std::reference_wrapper<ExchangeLiveness>, idx_t>>
    producer_execute_stages;
  for (idx_t stage_idx = 0; stage_idx < stage_count; stage_idx++) {
    auto& stage = schedule.stages[stage_idx];
    if (stage.type != PipelineScheduleStageType::EXECUTE) {
      continue;
    }
    execute_stages.emplace(*stage.pipeline, stage_idx);
    auto exchange = producing_exchange(stage);
    stage_producing_exchange[stage_idx] = exchange;
    if (exchange) {
      producer_execute_stages.emplace_back(*exchange, stage_idx);
    }
  }
  auto record_execute_stage =
    [&](const PipelineBufferedConsumerRecord& record) {
      auto entry = execute_stages.find(record.pipeline.get());
      return entry == execute_stages.end() ? optional_idx()
                                           : optional_idx(entry->second);
    };

  reference_map_t<Pipeline, std::reference_wrapper<ExchangeLiveness>>
    producer_pipeline_exchange;
  for (auto& record : data.buffered_consumers) {
    if (record.demoted) {
      continue;
    }
    auto entry = exchanges.find(record.cte.get());
    D_ASSERT(entry != exchanges.end());
    producer_pipeline_exchange.emplace(*record.cte_dependency, entry->second);
  }

  std::vector<bool> stage_live(stage_count, false);
  auto dependencies_live = [&](const PipelineScheduleStage& stage) {
    for (auto dependency : stage.dependencies) {
      if (!stage_live[dependency]) {
        return false;
      }
    }
    for (auto dependency : stage.analysis_dependencies) {
      if (is_own_producer_eof(stage, dependency)) {
        continue;
      }
      auto target_exchange = producing_exchange(schedule.stages[dependency]);
      if (target_exchange) {
        if (!target_exchange->finishes) {
          return false;
        }
      } else if (!stage_live[dependency]) {
        return false;
      }
    }
    return true;
  };
  auto producers_startable = [&](const ExchangeLiveness& exchange) {
    for (auto& entry : producer_execute_stages) {
      if (&entry.first.get() != &exchange) {
        continue;
      }
      auto& stage = schedule.stages[entry.second];
      for (auto dependency : stage.dependencies) {
        if (stage_live[dependency] ||
            producing_exchange(schedule.stages[dependency]).get() ==
              &exchange) {
          continue;
        }
        return false;
      }
      for (auto dependency : stage.analysis_dependencies) {
        if (stage_live[dependency] || is_own_producer_eof(stage, dependency)) {
          continue;
        }
        auto target_exchange = producing_exchange(schedule.stages[dependency]);
        if (target_exchange &&
            (target_exchange->live || target_exchange.get() == &exchange)) {
          continue;
        }
        return false;
      }
    }
    return true;
  };

  bool changed = true;
  while (changed) {
    changed = false;
    for (auto& entry : exchanges) {
      auto& exchange = entry.second;
      if (exchange.live) {
        continue;
      }
      if (!producers_startable(exchange)) {
        continue;
      }
      bool all_draining = true;
      if (!exchange.has_direct) {
        for (auto& record_ref : exchange.records) {
          auto& record = record_ref.get();
          auto execute_stage = record_execute_stage(record);
          if (!execute_stage.IsValid()) {
            continue;
          }
          if (!dependencies_live(schedule.stages[execute_stage.GetIndex()])) {
            all_draining = false;
            break;
          }
          auto consumer_sink_exchange =
            stage_producing_exchange[execute_stage.GetIndex()];
          if (consumer_sink_exchange && !consumer_sink_exchange->live) {
            all_draining = false;
            break;
          }
        }
      }
      if (all_draining) {
        exchange.live = true;
        changed = true;
      }
    }
    for (auto& entry : exchanges) {
      auto& exchange = entry.second;
      if (!exchange.live || exchange.finishes) {
        continue;
      }
      bool inputs_finish = true;
      for (auto& producer_entry : producer_execute_stages) {
        if (&producer_entry.first.get() != &exchange) {
          continue;
        }
        for (auto& dataflow : schedule.stages[producer_entry.second]
                                .pipeline->GetDataflowDependencies()) {
          auto producer = dataflow.lock();
          D_ASSERT(producer);
          auto upstream = producer_pipeline_exchange.find(*producer);
          if (upstream == producer_pipeline_exchange.end() ||
              !upstream->second.get().finishes) {
            inputs_finish = false;
            break;
          }
        }
        if (!inputs_finish) {
          break;
        }
      }
      if (inputs_finish) {
        exchange.finishes = true;
        changed = true;
      }
    }
    for (idx_t stage_idx = 0; stage_idx < stage_count; stage_idx++) {
      if (stage_live[stage_idx]) {
        continue;
      }
      auto& stage = schedule.stages[stage_idx];
      if (!dependencies_live(stage)) {
        continue;
      }
      auto exchange = stage_producing_exchange[stage_idx];
      if (exchange && !exchange->live) {
        continue;
      }
      stage_live[stage_idx] = true;
      changed = true;
    }
  }

  std::vector<bool> walked(stage_count, false);
  auto collect_gating_edges = [&](idx_t seed_stage) {
    std::vector<idx_t> worklist{seed_stage};
    while (!worklist.empty()) {
      auto stage_idx = worklist.back();
      worklist.pop_back();
      if (walked[stage_idx]) {
        continue;
      }
      walked[stage_idx] = true;
      auto& stage = schedule.stages[stage_idx];
      for (auto dependency : stage.dependencies) {
        if (stage_live[dependency]) {
          continue;
        }
        auto& target = schedule.stages[dependency];
        if (stage.type == PipelineScheduleStageType::EXECUTE &&
            target.type == PipelineScheduleStageType::EXECUTE) {
          optional_candidates.emplace_back(*stage.pipeline, *target.pipeline);
        }
        worklist.push_back(dependency);
      }
      for (auto dependency : stage.analysis_dependencies) {
        if (is_own_producer_eof(stage, dependency)) {
          continue;
        }
        auto target_exchange = producing_exchange(schedule.stages[dependency]);
        if (!stage_live[dependency] ||
            (target_exchange && !target_exchange->finishes)) {
          worklist.push_back(dependency);
        }
      }
    }
  };
  for (auto& record : data.buffered_consumers) {
    if (record.demoted) {
      continue;
    }
    auto entry = exchanges.find(record.cte.get());
    if (entry == exchanges.end() || entry->second.live) {
      continue;
    }
    auto execute_stage = record_execute_stage(record);
    if (execute_stage.IsValid()) {
      collect_gating_edges(execute_stage.GetIndex());
    }
    for (auto& producer_entry : producer_execute_stages) {
      if (&producer_entry.first.get() == &entry->second) {
        collect_gating_edges(producer_entry.second);
      }
    }
  }

  optional_ptr<PipelineBufferedConsumerRecord> fallback;
  for (auto& record : data.buffered_consumers) {
    if (record.demoted) {
      continue;
    }
    auto entry = exchanges.find(record.cte.get());
    if (entry == exchanges.end() || entry->second.live) {
      continue;
    }
    auto execute_stage = record_execute_stage(record);
    if (execute_stage.IsValid() &&
        !dependencies_live(schedule.stages[execute_stage.GetIndex()])) {
      return &record;
    }
    if (!fallback) {
      fallback = &record;
    }
  }
  return fallback;
}

void PipelineBuildState::AddCTEPipelineSelection(
  PhysicalCTE& cte, Pipeline& pipeline,
  std::shared_ptr<Pipeline> cte_dependency, bool dependency_added) {
  D_ASSERT(data->cte_selection_map.find(cte) == data->cte_selection_map.end());
  data->cte_selection_map.emplace(cte, data->cte_selections.size());
  data->cte_selections.emplace_back(cte, pipeline, std::move(cte_dependency),
                                    dependency_added);
}

void PipelineBuildState::ResolveExternalInputs(
  std::span<const std::shared_ptr<MetaPipeline>> meta_pipelines,
  bool schedule_runtime_filters) {
  if (data->external_input_candidates.empty() &&
      data->buffered_consumers.empty()) {
    return;
  }
  if (!data->external_input_candidates.empty()) {
    SelectExternalInputCandidates(*data);
  }
  auto build_schedule = [&] {
    auto schedule = BuildPipelineSchedule(meta_pipelines);
    if (schedule_runtime_filters) {
      AddRuntimeFilterDependencies(*schedule);
    }
    return schedule;
  };
  auto activate_candidate = [&](PipelineExternalInputCandidate& candidate) {
    D_ASSERT(candidate.UsesExternalInput());
    auto& pipeline = candidate.pipeline.get();
    pipeline.RemoveDependency(candidate.cte_dependency);
    SetPipelineSource(pipeline, candidate.external_source.get());
    pipeline.SetExternalInput(candidate.cte.get().GetProducerPipelines());
    data->cte_selections[candidate.selection_idx].direct_candidate_count++;
  };
  auto restore_materialized_candidate =
    [&](PipelineExternalInputCandidate& candidate) {
      D_ASSERT(candidate.UsesExternalInput());
      auto& pipeline = candidate.pipeline.get();
      pipeline.ClearExternalInput();
      SetPipelineSource(pipeline, candidate.materialized_source.get());
      pipeline.AddDependency(candidate.cte_dependency);
      candidate.input_mode =
        PipelineExternalInputCandidate::InputMode::MATERIALIZED_CYCLE;

      auto& selection = data->cte_selections[candidate.selection_idx];
      D_ASSERT(selection.direct_candidate_count > 0);
      selection.direct_candidate_count--;
      if (selection.direct_candidate_count == 0 &&
          selection.fallback_dependency_added &&
          !selection.fallback_dependency_active) {
        selection.pipeline.get().AddDependency(selection.cte_dependency);
        selection.fallback_dependency_active = true;
      }
    };
  for (auto& candidate : data->external_input_candidates) {
    if (candidate.UsesExternalInput()) {
      activate_candidate(candidate);
    }
  }
  for (auto& selection : data->cte_selections) {
    if (selection.direct_candidate_count == 0 ||
        !selection.fallback_dependency_active) {
      continue;
    }
    selection.pipeline.get().RemoveDependency(selection.cte_dependency);
    selection.fallback_dependency_active = false;
  }

  auto demote_buffered_consumer = [&](PipelineBufferedConsumerRecord& record) {
    auto& pipeline = record.pipeline.get();
    pipeline.RemoveDataflowDependency(record.cte_dependency);
    SetPipelineSource(pipeline, record.materialized_source.get());
    pipeline.AddDependency(record.cte_dependency);
    record.cte.get().DemoteBufferedConsumer(record.consumer_idx);
    record.demoted = true;
    DUCKDB_LOG(pipeline.GetClientContext(), PhysicalOperatorLogType,
               record.cte.get(), "PhysicalCTE", "SelectConsumer",
               {{"consumer", absl::StrCat(record.consumer_idx)},
                {"mode", "MATERIALIZED"},
                {"reason", "GATED"}});
  };

  std::vector<RemovedOptionalPipelineDependency> removed_dependencies;
  while (true) {
    auto schedule = build_schedule();
    auto cycle = schedule->GetCycle();
    if (cycle.empty()) {
      const auto behind_producer =
        FindBufferedConsumersBehindProducer(*data, *schedule);
      if (!behind_producer.empty()) {
        absl::c_for_each(behind_producer, demote_buffered_consumer);
        continue;
      }
      std::vector<std::pair<std::reference_wrapper<Pipeline>,
                            std::reference_wrapper<Pipeline>>>
        optional_candidates;
      auto starved = FindExchangeStarvedBufferedConsumer(*data, *schedule,
                                                         optional_candidates);
      if (!starved) {
        break;
      }
      bool removed_optional = false;
      for (auto& candidate : optional_candidates) {
        if (MetaPipeline::RemoveOptionalDependency(candidate.first.get(),
                                                   candidate.second.get())) {
          removed_dependencies.emplace_back(candidate.first.get(),
                                            candidate.second.get());
          removed_optional = true;
          break;
        }
      }
      if (removed_optional) {
        continue;
      }
      demote_buffered_consumer(*starved);
      RestoreOptionalDependencies(removed_dependencies);
      continue;
    }
    if (RemoveOptionalDependencyInCycle(*schedule, cycle,
                                        removed_dependencies)) {
      continue;
    }
    auto candidate = FindExternalInputCandidateInCycle(*data, cycle);
    if (!candidate) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Cyclic dependency in pipeline schedule without "
                              "an external input candidate"));
    }
    restore_materialized_candidate(*candidate);
    RestoreOptionalDependencies(removed_dependencies);
  }

  for (idx_t removed_idx = removed_dependencies.size(); removed_idx > 0;
       removed_idx--) {
    auto& removed = removed_dependencies[removed_idx - 1];
    MetaPipeline::AddOptionalDependency(removed.pipeline, removed.dependency);
    auto probe_schedule = build_schedule();
    std::vector<std::pair<std::reference_wrapper<Pipeline>,
                          std::reference_wrapper<Pipeline>>>
      probe_candidates;
    if (!probe_schedule->HasCycle() &&
        !FindExchangeStarvedBufferedConsumer(*data, *probe_schedule,
                                             probe_candidates)) {
      removed_dependencies.erase(removed_dependencies.begin() +
                                 NumericCast<int64_t>(removed_idx - 1));
    } else {
      MetaPipeline::RemoveOptionalDependency(removed.pipeline,
                                             removed.dependency);
    }
  }

  for (auto& candidate : data->external_input_candidates) {
    auto& pipeline = candidate.pipeline.get();
    auto& cte = candidate.cte.get();
    if (candidate.UsesExternalInput()) {
      cte.RegisterDirectConsumer(pipeline, candidate.consumer_idx);
      DUCKDB_LOG(pipeline.GetClientContext(), PhysicalOperatorLogType, cte,
                 "PhysicalCTE", "SelectConsumer",
                 {{"consumer", absl::StrCat(candidate.consumer_idx)},
                  {"mode", "DIRECT"}});
    } else {
      cte.RegisterMaterializedConsumer(candidate.consumer_idx);
      DUCKDB_LOG(
        pipeline.GetClientContext(), PhysicalOperatorLogType, cte,
        "PhysicalCTE", "SelectConsumer",
        {{"consumer", absl::StrCat(candidate.consumer_idx)},
         {"mode", "MATERIALIZED"},
         {"reason",
          candidate.input_mode ==
              PipelineExternalInputCandidate::InputMode::MATERIALIZED_CYCLE
            ? "CYCLE"
            : "COST"}});
    }
  }

  for (auto& selection : data->cte_selections) {
    selection.cte.get().SetPipelineSelectionResolved();
  }
  D_ASSERT(!build_schedule()->HasCycle());
}

}  // namespace duckdb
