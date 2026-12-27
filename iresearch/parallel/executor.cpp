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

#include "iresearch/execution/executor.hpp"

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <chrono>
#include <thread>

#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/time_point.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/execution/operator/helper/physical_result_collector.hpp"
#include "iresearch/execution/operator/set/physical_cte.hpp"
#include "iresearch/execution/operator/set/physical_recursive_cte.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/main/buffered_data/buffered_data.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/meta_pipeline.hpp"
#include "iresearch/parallel/pipeline_complete_event.hpp"
#include "iresearch/parallel/pipeline_event.hpp"
#include "iresearch/parallel/pipeline_executor.hpp"
#include "iresearch/parallel/pipeline_finish_event.hpp"
#include "iresearch/parallel/pipeline_initialize_event.hpp"
#include "iresearch/parallel/pipeline_prepare_finish_event.hpp"
#include "iresearch/parallel/pipeline_schedule.hpp"
#include "iresearch/parallel/progress_verifier.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

Executor::DriverScope::DriverScope(Executor& executor_p)
  : executor(executor_p) {
  absl::MutexLock slot_lock(executor.inline_task_lock);
  executor.drivers.push_back(std::this_thread::get_id());
}

Executor::DriverScope::~DriverScope() {
  absl::MutexLock slot_lock(executor.inline_task_lock);
  auto entry = std::find(executor.drivers.rbegin(), executor.drivers.rend(),
                         std::this_thread::get_id());
  D_ASSERT(entry != executor.drivers.rend());
  executor.drivers.erase(std::next(entry).base());
}

bool Executor::TrySubmitInlineTask(const std::shared_ptr<Task>& task_p) {
  if (!caller_drives) {
    return false;
  }
  {
    absl::MutexLock slot_lock(inline_task_lock);
    if (inline_task) {
      return false;
    }
    if (absl::c_linear_search(drivers, std::this_thread::get_id())) {
      inline_task = task_p;
      // The slot bypasses ConcurrentQueue::Enqueue, which normally stamps the
      // token (the ProcessPartial reschedule path reads it).
      inline_task->token = *producer;
      return true;
    }
  }
  std::function<void()> wake;
  {
    absl::MutexLock elock(executor_lock);
    if (cancelled || listener != Listener::Driver) {
      return false;
    }
    {
      absl::MutexLock slot_lock(inline_task_lock);
      if (inline_task) {
        return false;
      }
      inline_task = task_p;
      inline_task->token = *producer;
    }
    wake = TakeListener(Listener::Driver);
  }
  wake();
  return true;
}

Executor::Executor(ClientContext& context)
  : context(context), executor_tasks(0), blocked_thread_time(0) {}

Executor::~Executor() {
  D_ASSERT(Exception::UncaughtException() || executor_tasks == 0);
}

Executor& Executor::Get(ClientContext& context) {
  return context.GetExecutor();
}

void Executor::AddEvent(std::shared_ptr<Event> event) {
  absl::MutexLock elock(executor_lock);
  if (cancelled) {
    return;
  }
  events.push_back(std::move(event));
}

struct ScheduleEventData {
  ScheduleEventData(
    const std::vector<std::shared_ptr<MetaPipeline>>& meta_pipelines,
    std::vector<std::shared_ptr<Event>>& events, bool initial_schedule)
    : meta_pipelines(meta_pipelines),
      events(events),
      initial_schedule(initial_schedule) {}

  const std::vector<std::shared_ptr<MetaPipeline>>& meta_pipelines;
  std::vector<std::shared_ptr<Event>>& events;
  bool initial_schedule;
};

static std::shared_ptr<Event> CreatePipelineScheduleEvent(
  const PipelineScheduleStage& stage, bool initial_schedule) {
  switch (stage.type) {
    case PipelineScheduleStageType::INITIALIZE:
      return std::make_shared<PipelineInitializeEvent>(stage.pipeline);
    case PipelineScheduleStageType::EXECUTE: {
      auto result = std::make_shared<PipelineEvent>(stage.pipeline);
      if (stage.pipeline->IsExternalInput()) {
        stage.pipeline->SetExternalInputEvent(result);
      }
      return result;
    }
    case PipelineScheduleStageType::PREPARE_FINISH:
      return std::make_shared<PipelinePrepareFinishEvent>(stage.pipeline);
    case PipelineScheduleStageType::FINISH:
      return std::make_shared<PipelineFinishEvent>(stage.pipeline);
    case PipelineScheduleStageType::COMPLETE:
      return std::make_shared<PipelineCompleteEvent>(stage.pipeline->executor,
                                                     initial_schedule);
    default:
      throw InternalException("Unsupported pipeline schedule stage");
  }
}

void Executor::ScheduleEventsInternal(ScheduleEventData& event_data) {
  auto& events = event_data.events;
  D_ASSERT(events.empty());

  auto schedule = BuildPipelineSchedule(event_data.meta_pipelines);
  if (schedule->HasCycle(PipelineScheduleGraph::SCHEDULED)) {
    throw InternalException("Cyclic dependency in pipeline schedule");
  }
  if (event_data.initial_schedule && recursive_ctes.empty()) {
    ScheduleRuntimeFilters(*schedule);
  }
  events.reserve(schedule->stages.size());
  for (auto& stage : schedule->stages) {
    events.push_back(
      CreatePipelineScheduleEvent(stage, event_data.initial_schedule));
  }
  for (idx_t stage_idx = 0; stage_idx < schedule->stages.size(); stage_idx++) {
    for (auto dependency : schedule->stages[stage_idx].dependencies) {
      events[stage_idx]->AddDependency(*events[dependency]);
    }
  }
  for (auto& pipeline : schedule->initialize_on_schedule_pipelines) {
    pipeline.get().ResetSource(true);
  }

  // verify that we have no cyclic dependencies
  VerifyScheduledEvents(events);

  // schedule the pipelines that do not have dependencies
  for (auto& event : events) {
    if (!event->HasDependencies()) {
      event->Schedule();
      if (!event->HasTasks() && !event->IsFinished() &&
          event->AutoFinishWithoutTasks()) {
        event->Finish();
      }
    }
  }
}

void Executor::ScheduleEvents(
  const std::vector<std::shared_ptr<MetaPipeline>>& meta_pipelines) {
  ScheduleEventData event_data(meta_pipelines, events, true);
  ScheduleEventsInternal(event_data);
}

void Executor::VerifyScheduledEvents(
  const std::vector<std::shared_ptr<Event>>& events) {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  const idx_t count = events.size();
  std::vector<std::reference_wrapper<Event>> vertices;
  vertices.reserve(count);
  for (const auto& event : events) {
    vertices.push_back(*event);
  }
  std::vector<bool> visited(count, false);
  std::vector<bool> recursion_stack(count, false);
  for (idx_t i = 0; i < count; i++) {
    VerifyScheduledEventsInternal(i, vertices, visited, recursion_stack);
  }
#endif
}

void Executor::VerifyScheduledEventsInternal(
  const idx_t vertex,
  const std::vector<std::reference_wrapper<Event>>& vertices,
  std::vector<bool>& visited, std::vector<bool>& recursion_stack) {
  D_ASSERT(!recursion_stack[vertex]);  // this vertex is in the recursion stack:
                                       // circular dependency!
  if (visited[vertex]) {
    return;  // early out: we already visited this vertex
  }

  auto& parents = vertices[vertex].get().GetParentsVerification();
  if (parents.empty()) {
    return;  // early out: outgoing edges
  }

  // create a vector the indices of the adjacent events
  std::vector<idx_t> adjacent;
  const idx_t count = vertices.size();
  for (auto parent : parents) {
    idx_t i;
    for (i = 0; i < count; i++) {
      if (RefersToSameObject(vertices[i], parent)) {
        adjacent.push_back(i);
        break;
      }
    }
    D_ASSERT(i != count);  // dependency must be in there somewhere
  }

  // mark vertex as visited and add to recursion stack
  visited[vertex] = true;
  recursion_stack[vertex] = true;

  // recurse into adjacent vertices
  for (const auto& i : adjacent) {
    VerifyScheduledEventsInternal(i, vertices, visited, recursion_stack);
  }

  // remove vertex from recursion stack
  recursion_stack[vertex] = false;
}

void Executor::AddRecursiveCTE(PhysicalOperator& rec_cte) {
  recursive_ctes.push_back(rec_cte);
}

bool Executor::NextExecutor() {
  if (root_pipeline_idx >= root_pipelines.size()) {
    return false;
  }
  root_pipelines[root_pipeline_idx]->Reset();
  root_executor = std::make_unique<PipelineExecutor>(
    context, *root_pipelines[root_pipeline_idx]);
  root_pipeline_idx++;
  return true;
}

void Executor::VerifyPipeline(Pipeline& pipeline) {
  D_ASSERT(!pipeline.ToString().empty());
  auto operators = pipeline.GetOperators();
  for (auto& other_pipeline : pipelines) {
    auto other_operators = other_pipeline->GetOperators();
    for (idx_t op_idx = 0; op_idx < operators.size(); op_idx++) {
      for (idx_t other_idx = 0; other_idx < other_operators.size();
           other_idx++) {
        auto& left = operators[op_idx].get();
        auto& right = other_operators[other_idx].get();
        if (left.Equals(right)) {
          D_ASSERT(right.Equals(left));
        } else {
          D_ASSERT(!right.Equals(left));
        }
      }
    }
  }
}

void Executor::VerifyPipelines() {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  for (auto& pipeline : pipelines) {
    VerifyPipeline(*pipeline);
  }
#endif
}

void Executor::Initialize(std::unique_ptr<PhysicalOperator> physical_plan_p) {
  Reset();
  owned_plan = std::move(physical_plan_p);
  InitializeInternal(*owned_plan);
}

void Executor::InitializeInternal(PhysicalOperator& plan) {
  auto& scheduler = TaskScheduler::GetScheduler(context);
  // Initialize runs synchronously on the query driver's thread; events it
  // schedules may skip the worker wake (Event::SetTasks).
  DriverScope driver_scope(*this);
  {
    absl::MutexLock elock(executor_lock);
    physical_plan = &plan;

    this->profiler = context.profiler;
    this->producer = scheduler.CreateProducer(
      driver_only ? scheduler.CreateAccount(SchedulerClass::DRIVER)
                  : context.GetSchedulerAccount());

    const auto verify_progress = SDB_FAILURE_ARMED("verify_progress")
                                   ? DebugProgressVerification::ERROR
                                 : SDB_FAILURE_ARMED("verify_progress_log")
                                   ? DebugProgressVerification::LOG
                                   : DebugProgressVerification::NONE;
    if (verify_progress != DebugProgressVerification::NONE) {
      progress_verifier = std::make_unique<ProgressVerifier>(
        context, verify_progress,
        SDB_FAILURE_VALUE("verify_progress_ignore").value_or(""));
    }

    // build and ready the pipelines
    PipelineBuildState state;
    auto root_pipeline = std::make_shared<MetaPipeline>(*this, state, nullptr);
    root_pipeline->Build(*physical_plan);

    // Resolve graph-dependent input modes after every pipeline and dependency
    // has been constructed.
    std::vector<std::shared_ptr<MetaPipeline>> to_schedule;
    root_pipeline->GetMetaPipelines(to_schedule, true, true);
    state.ResolveExternalInputs(to_schedule, recursive_ctes.empty());

    profiler->Initialize(plan);
    root_pipeline->Ready();

    // ready recursive cte pipelines too
    for (auto& rec_cte_ref : recursive_ctes) {
      auto& rec_cte = downCast<PhysicalRecursiveCTE>(rec_cte_ref.get());
      rec_cte.recursive_meta_pipeline->Ready();
    }

    // set root pipelines, i.e., all pipelines that end in the final sink
    root_pipeline->GetPipelines(root_pipelines, false);
    root_pipeline_idx = 0;

    // number of 'PipelineCompleteEvent's is equal to the number of meta
    // pipelines, so we have to set it here
    total_pipelines = to_schedule.size();

    // collect all pipelines from the root pipelines (recursively) for the
    // progress bar and verify them
    root_pipeline->GetPipelines(pipelines, true);

    // finally, verify and schedule
    VerifyPipelines();
    ScheduleEvents(to_schedule);
  }
}

bool Executor::IsCancelled() {
  absl::MutexLock elock(executor_lock);
  return cancelled;
}

void Executor::CancelTasks() {
  task.reset();
  {
    absl::MutexLock guard(result_buffer_lock);
    result_buffer.reset();
  }
  std::function<void()> wake;
  reference_map_t<Task, std::shared_ptr<Task>> to_destroy;
  reference_map_t<Task, std::shared_ptr<Task>> early_to_destroy;
  {
    absl::MutexLock elock(executor_lock);
    // mark the query as cancelled so tasks will early-out
    cancelled = true;
    wake = TakeListener(Listener::Finish);
    to_destroy = std::move(to_be_rescheduled_tasks);
    to_be_rescheduled_tasks.clear();
    early_to_destroy = std::move(rescheduled_early);
    rescheduled_early.clear();
  }
  to_destroy.clear();
  early_to_destroy.clear();
  std::shared_ptr<Task> inline_to_destroy;
  {
    absl::MutexLock slot_lock(inline_task_lock);
    inline_to_destroy = std::move(inline_task);
  }
  inline_to_destroy.reset();
  // Drain all tasks first -- they hold references to pipelines/events/states,
  // so those must stay alive until all tasks have completed
  if (producer) {
    auto& scheduler = TaskScheduler::GetScheduler(context);
    std::shared_ptr<Task> task_from_producer;
    while (true) {
      {
        absl::MutexLock lk(producer->producer_lock);
        if (executor_tasks == 0) {
          break;
        }
        if (!scheduler.GetTaskFromProducerLocked(*producer,
                                                 task_from_producer)) {
          // Nothing to execute on this thread: wait until a task completes or
          // is enqueued
          TaskScheduler::BlockingScope blocking;
          producer->producer_cv.Wait(&producer->producer_lock);
          continue;
        }
      }
      // Discard the dequeued task without executing it.
      task_from_producer.reset();
    }
  }
  // Now safe to destroy pipelines, events and states -- no tasks reference them
  std::vector<std::shared_ptr<Pipeline>> finished;
  {
    absl::MutexLock elock(executor_lock);
    for (auto& rec_cte_ref : recursive_ctes) {
      auto& rec_cte = downCast<PhysicalRecursiveCTE>(rec_cte_ref.get());
      rec_cte.recursive_meta_pipeline.reset();
    }
    finished = std::move(pipelines);
    pipelines.clear();
    root_pipelines.clear();
    to_be_rescheduled_tasks.clear();
    rescheduled_early.clear();
    events.clear();
  }
  for (auto& pipeline : finished) {
    pipeline->ClearSource();
  }
  for (auto& pipeline : finished) {
    pipeline->ClearStates();
  }
  if (wake) {
    wake();
  }
}

bool Executor::WorkOnTasks() {
  auto& scheduler = TaskScheduler::GetScheduler(context);
  DriverScope driver_scope(*this);

  bool did_work = false;
  for (;;) {
    std::shared_ptr<Task> task_from_producer;
    {
      absl::MutexLock slot_lock(inline_task_lock);
      task_from_producer = std::move(inline_task);
    }
    if (!task_from_producer &&
        !scheduler.GetTaskFromProducer(*producer, task_from_producer)) {
      break;
    }
    did_work = true;
    auto res = task_from_producer->Execute(TaskExecutionMode::PROCESS_ALL);
    if (res == TaskExecutionResult::TASK_BLOCKED) {
      task_from_producer->Deschedule();
    }
    task_from_producer.reset();
  }
  return did_work;
}

void Executor::UnregisterTask() {
  auto tasks = executor_tasks.load(std::memory_order_relaxed);
  while (tasks > 1) {
    if (executor_tasks.compare_exchange_weak(tasks, tasks - 1)) {
      return;
    }
  }
  const absl::MutexLock producer_lock(producer->producer_lock);
  executor_tasks--;
  producer->epoch++;
  producer->producer_cv.SignalAll();
}

void Executor::WakeWaiters() {
  const absl::MutexLock producer_lock(producer->producer_lock);
  producer->epoch++;
  producer->producer_cv.SignalAll();
}

void Executor::WaitForTask() {
  WaitForTask([] { return false; });
}

void Executor::WaitForTask(absl::FunctionRef<bool()> is_done) {
  static constexpr std::chrono::microseconds WAIT_TIME_MS =
    std::chrono::microseconds(WAIT_TIME * 1000);
  auto begin = TimePoint::Tick();
  idx_t epoch;
  {
    absl::MutexLock l(executor_lock);
    auto end = TimePoint::Tick();
    blocked_thread_time +=
      NumericCast<idx_t>(TimePoint::ElapsedMicros(begin, end));
    {
      const absl::MutexLock producer_guard(producer->producer_lock);
      epoch = producer->epoch;
    }
    if (ExecutionIsFinished() || is_done()) {
      return;
    }
    if (ResultCollectorIsBlocked()) {
      // Only the consumer's decision or pop lets the query progress, so waiting
      // here is pointless
      return;
    }
    if (TaskScheduler::GetScheduler(context).GetTaskCountForProducer(
          *producer) > 0) {
      // A new task is available for the calling thread, the next step will make
      // progress without waiting
      return;
    }
  }
  // Nothing to run on this thread, all remaining tasks are either running on
  // other threads or descheduled.
  const auto wait_begin = TimePoint::Tick();
  {
    TaskScheduler::BlockingScope blocking;
    absl::MutexLock producer_guard(producer->producer_lock);
    if (producer->epoch == epoch) {
      producer->producer_cv.WaitWithTimeout(&producer->producer_lock,
                                            absl::FromChrono(WAIT_TIME_MS));
    }
  }
  blocked_thread_time +=
    NumericCast<idx_t>(TimePoint::ElapsedMicros(wait_begin, TimePoint::Tick()));
}

void Executor::RescheduleTask(std::shared_ptr<Task>& task_p) {
  std::function<void()> wake;
  {
    absl::MutexLock l(executor_lock);
    if (cancelled) {
      return;
    }
    auto entry = to_be_rescheduled_tasks.find(*task_p);
    if (entry == to_be_rescheduled_tasks.end()) {
      auto& task_ref = *task_p;
      rescheduled_early.emplace(task_ref, task_p);
      return;
    }
    to_be_rescheduled_tasks.erase(entry);
    TaskScheduler::GetScheduler(context).ScheduleConcurrentTask(GetToken(),
                                                                task_p);
    wake = TakeListener(Listener::Driver);
  }
  if (wake) {
    wake();
  }
}

void Executor::AddToBeRescheduled(std::shared_ptr<Task>& task_p) {
  std::function<void()> wake;
  {
    absl::MutexLock l(executor_lock);
    if (cancelled) {
      return;
    }
    if (rescheduled_early.erase(*task_p) != 0) {
      TaskScheduler::GetScheduler(context).ScheduleConcurrentTask(GetToken(),
                                                                  task_p);
      wake = TakeListener(Listener::Driver);
    } else {
      if (to_be_rescheduled_tasks.find(*task_p) !=
          to_be_rescheduled_tasks.end()) {
        return;
      }
      // Save the reference before move -- evaluation order of operator[] key
      // and assignment value is unspecified pre-C++17
      auto& task_ref = *task_p;
      to_be_rescheduled_tasks[task_ref] = std::move(task_p);
      // Only a result-sink park needs the consumer, so only a store that can
      // park wakes it
      if (ResultStoreCanPark()) {
        WakeWaiters();
        if (listener == Listener::Driver && ResultCollectorIsBlocked()) {
          // A streaming result chunk is ready (the collector blocked waiting
          // for Fetch): the next ExecuteTask will return READY. Wake an async
          // driver parked on NO_TASKS.
          wake = TakeListener(Listener::Driver);
        }
      }
    }
  }
  if (wake) {
    wake();
  }
}

std::function<void()> Executor::SetOnFinished(
  std::function<void()> on_finished_arg) {
  absl::MutexLock l(executor_lock);
  if (ExecutionIsFinished()) {
    return on_finished_arg;
  }
  SetListener(Listener::Finish, std::move(on_finished_arg));
  return {};
}

void Executor::SetListener(Listener kind, std::function<void()> callback) {
  D_ASSERT(listener == Listener::None || listener == kind);
  listener = kind;
  on_wake = std::move(callback);
}

std::function<void()> Executor::TakeListener(Listener kind) {
  if (listener == Listener::None || listener != kind) {
    return {};
  }
  listener = Listener::None;
  return std::move(on_wake);
}

void Executor::NotifyFinished() {
  std::function<void()> wake;
  {
    absl::MutexLock l(executor_lock);
    wake = TakeListener(listener);
  }
  if (wake) {
    wake();
  }
}

bool Executor::ExecutionIsFinished() {
  return completed_pipelines >= total_pipelines || HasError();
}

QueryResultState Executor::ExecuteTask(
  std::function<void()> on_reschedule_arg) {
  DriverScope driver_scope(*this);
  // Only executor should return NO_TASKS_AVAILABLE
  D_ASSERT(execution_result != QueryResultState::NO_TASKS_AVAILABLE);
  if (execution_result != QueryResultState::NOT_READY &&
      ExecutionIsFinished()) {
    return execution_result;
  }
  if (completed_pipelines < total_pipelines) {
    if (!task) {
      {
        absl::MutexLock slot_lock(inline_task_lock);
        task = std::move(inline_task);
      }
      if (!task) {
        TaskScheduler::GetScheduler(context).GetTaskFromProducer(*producer,
                                                                 task);
      }
    }
    if (!task && !HasError()) {
      return IdleState(std::move(on_reschedule_arg));
    }
    if (task) {
      // partially process the task
      TaskScheduler::DriverSlice slice;
      auto result = task->Execute(TaskExecutionMode::PROCESS_PARTIAL);
      if (result == TaskExecutionResult::TASK_BLOCKED) {
        task->Deschedule();
        task.reset();
      } else if (result == TaskExecutionResult::TASK_FINISHED) {
        task.reset();
      } else if (result == TaskExecutionResult::TASK_ERROR) {
        if (!HasError()) {
          // This is very much unexpected, TASK_ERROR means this executor should
          // have an Error
          throw InternalException(
            "A task executed within Executor::ExecuteTask, from own producer, "
            "returned "
            "TASK_ERROR without setting error on the Executor");
        }
      }
    }
    if (!HasError()) {
      // we (partially) processed a task and no exceptions were thrown
      // give back control to the caller
      if (task && TaskScheduler::ShouldYield()) {
        auto& token = *task->token;
        TaskScheduler::GetScheduler(context).ScheduleTask(token, task);
        task.reset();
      }
      return QueryResultState::NOT_READY;
    }
    FailExecution();
  }
  return FinishExecution();
}

QueryResultState Executor::IdleState(std::function<void()> on_reschedule_arg) {
  absl::MutexLock l(executor_lock);
  {
    absl::MutexLock slot_lock(inline_task_lock);
    if (inline_task) {
      // A concurrent driver (e.g. a cancelling thread inside
      // WorkOnTasks) filled the bypass slot after our fetch; loop
      // around instead of parking past it.
      return QueryResultState::NOT_READY;
    }
  }
  if (driver_only &&
      TaskScheduler::GetScheduler(context).GetTaskCountForProducer(*producer) !=
        0) {
    return QueryResultState::NOT_READY;
  }
  if (to_be_rescheduled_tasks.empty()) {
    if (completed_pipelines >= total_pipelines || HasError()) {
      return QueryResultState::NOT_READY;
    }
    // Park the async driver: store its wake callback (fired on completion /
    // result-ready / error / unblock) instead of returning for the caller to
    // busy-poll NO_TASKS.
    if (on_reschedule_arg) {
      SetListener(Listener::Driver, std::move(on_reschedule_arg));
    }
    return QueryResultState::NO_TASKS_AVAILABLE;
  }
  // At least one task is blocked
  if (ResultCollectorIsBlocked()) {
    return QueryResultState::READY;
  }
  if (on_reschedule_arg) {
    SetListener(Listener::Driver, std::move(on_reschedule_arg));
  }
  return QueryResultState::BLOCKED;
}

void Executor::FailExecution() {
  execution_result = QueryResultState::EXECUTION_ERROR;
  // an exception has occurred executing one of the pipelines
  // we need to cancel all tasks associated with this executor
  CancelTasks();
  ThrowException();
}

QueryResultState Executor::FinishExecution() {
  D_ASSERT(!task);
  reference_map_t<Task, std::shared_ptr<Task>> early_to_destroy;
  absl::MutexLock elock(executor_lock);
  early_to_destroy = std::move(rescheduled_early);
  rescheduled_early.clear();
  if (progress_verifier && !HasError()) {
    auto progress_error = progress_verifier->Finalize(pipelines);
    if (!progress_error.empty()) {
      error_manager.PushError(
        ErrorData(ExceptionType::INVALID_INPUT, progress_error));
    }
  }
  NextExecutor();
  if (HasError()) {  // LCOV_EXCL_START
    // an exception has occurred executing one of the pipelines
    execution_result = QueryResultState::EXECUTION_ERROR;
    ThrowException();
  }  // LCOV_EXCL_STOP
  execution_result = QueryResultState::FINISHED;
  return execution_result;
}

void Executor::Reset() {
  absl::MutexLock elock(executor_lock);
  physical_plan = nullptr;
  cancelled = false;
  {
    absl::MutexLock slot_lock(inline_task_lock);
    inline_task.reset();
  }
  root_executor.reset();
  root_pipelines.clear();
  root_pipeline_idx = 0;
  completed_pipelines = 0;
  total_pipelines = 0;
  error_manager.Reset();
  progress_verifier.reset();
  pipelines.clear();
  events.clear();
  to_be_rescheduled_tasks.clear();
  rescheduled_early.clear();
  execution_result = QueryResultState::NOT_READY;
}

std::shared_ptr<Pipeline> Executor::CreateChildPipeline(Pipeline& current,
                                                        PhysicalOperator& op) {
  D_ASSERT(!current.operators.empty());
  D_ASSERT(op.IsSource());
  // found another operator that is a source, schedule a child pipeline
  // 'op' is the source, and the sink is the same
  auto child_pipeline = std::make_shared<Pipeline>(*this);
  child_pipeline->sink = current.sink;
  child_pipeline->source = &op;

  // the child pipeline has the same operators up until 'op'
  for (auto current_op : current.operators) {
    if (&current_op.get() == &op) {
      break;
    }
    child_pipeline->operators.push_back(current_op);
  }

  return child_pipeline;
}

std::vector<LogicalType> Executor::GetTypes() {
  D_ASSERT(physical_plan);
  return physical_plan->GetTypes();
}

void Executor::PushError(ErrorData exception) {
  // push the exception onto the stack
  error_manager.PushError(std::move(exception));
  // interrupt execution of any other pipelines that belong to this executor
  context.interrupt_state = ClientInterruptState::INTERRUPTED;
  for (auto& pipeline : pipelines) {
    pipeline->FinishSourceAndPreventBlocking(context);
    pipeline->PreventSinkBlocking();
  }
  WakeWaiters();
  // Wake an async driver parked on NO_TASKS so it re-runs ExecuteTask and
  // observes the error (the query will not complete, so the
  // completion/result-ready wakes would never fire).
  NotifyFinished();
}

bool Executor::HasError() { return error_manager.HasError(); }

ErrorData Executor::GetError() { return error_manager.GetError(); }

void Executor::ThrowException() { error_manager.ThrowException(); }

void Executor::Flush(ThreadContext& thread_context) {
  if (!thread_context.profiler.IsEnabled()) {
    return;
  }
  auto global_profiler = profiler;
  if (global_profiler) {
    global_profiler->Flush(thread_context.profiler);

    auto blocked_time = blocked_thread_time.load();
    global_profiler->SetBlockedTime(double(blocked_time) / 1000.0 / 1000.0);
  }
}

idx_t Executor::GetPipelinesProgress(
  ProgressData& progress) {  // LCOV_EXCL_START
  absl::MutexLock elock(executor_lock);

  progress.done = 0;
  progress.total = 0;
  idx_t count_invalid = 0;
  for (auto& pipeline : pipelines) {
    ProgressData p;
    if (!pipeline->GetProgress(p)) {
      count_invalid++;
    } else {
      progress.Add(p);
    }
  }
  return count_invalid;
}  // LCOV_EXCL_STOP

bool Executor::HasResultCollector() {
  return physical_plan->type == PhysicalOperatorType::RESULT_COLLECTOR;
}

bool Executor::HasStreamingResultCollector() {
  if (!HasResultCollector()) {
    return false;
  }
  auto& result_collector = downCast<PhysicalResultCollector>(*physical_plan);
  return result_collector.IsStreaming();
}

void Executor::SetResultBuffer(std::shared_ptr<BufferedData> result_buffer_p) {
  absl::MutexLock guard(result_buffer_lock);
  result_buffer = std::move(result_buffer_p);
}

std::shared_ptr<BufferedData> Executor::GetResultBuffer() {
  absl::MutexLock guard(result_buffer_lock);
  return result_buffer;
}

bool Executor::ResultStoreCanPark() {
  if (!HasStreamingResultCollector()) {
    return false;
  }
  auto buffer = GetResultBuffer();
  // The store was settled on retained at submission: producers append and never
  // park
  return !buffer || buffer->Lifetime() != ResultLifetime::RETAINED;
}

bool Executor::ResultCollectorIsBlocked() {
  // A store that cannot park never waits on the consumer, so the retained hot
  // path skips the rest
  if (!ResultStoreCanPark()) {
    return false;
  }
  auto buffer = GetResultBuffer();
  if (buffer) {
    return buffer->WaitsOnConsumer();
  }
  auto& result_collector = downCast<PhysicalResultCollector>(*physical_plan);
  // The sink state is published by a pipeline initialize task on a worker,
  // under the operator lock. Read it under the same lock, or readiness is
  // reported before GetResult has a state to fetch from
  absl::MutexLock guard(result_collector.lock);
  if (!result_collector.sink_state) {
    return false;
  }
  // A custom streaming collector has no parked-producer notion, and must never
  // be waited on forever
  return result_collector.IsStreaming();
}

std::unique_ptr<QueryResult> Executor::GetResult() {
  D_ASSERT(HasResultCollector());
  auto& result_collector = downCast<PhysicalResultCollector>(*physical_plan);
  D_ASSERT(result_collector.sink_state);
  return result_collector.GetResult(*result_collector.sink_state);
}

}  // namespace duckdb
