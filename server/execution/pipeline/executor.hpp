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

#pragma once

#include <absl/synchronization/mutex.h>

#include <functional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/parallel/task_error_manager.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/system/thread.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/progress_data.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_state.hpp"

namespace duckdb {

class BufferedData;
class ClientContext;
class PhysicalOperator;
class PipelineExecutor;
class ProgressVerifier;
class QueryProfiler;
class ThreadContext;
class Task;

struct ProducerToken;
struct ScheduleEventData;

class Executor {
  friend class Pipeline;
  friend class PipelineTask;
  friend class PipelineBuildState;

 public:
  static constexpr idx_t WAIT_TIME = 20;

 public:
  explicit Executor(ClientContext& context);
  ~Executor();

  ClientContext& context;

 public:
  static Executor& Get(ClientContext& context);

  void Initialize(std::unique_ptr<PhysicalOperator> physical_plan);

  void CancelTasks();
  //! Whether the thread driving ExecuteTask holds a partially processed task.
  //! `task` is owned by that thread alone, so only it may call this.
  bool HasTaskInProgress() const { return task != nullptr; }
  //! Run one partial task slice on the calling thread and report the resulting
  //! state
  QueryResultState ExecuteTask(std::function<void()> on_reschedule_arg = {});
  void WaitForTask();
  std::function<void()> SetOnFinished(std::function<void()> on_finished_arg);

  void Reset();

  std::vector<LogicalType> GetTypes();

  //! Push a new error
  void PushError(irs::pg::SqlErrorData exception);

  irs::pg::SqlErrorData GetError() { return error_manager.GetError(); }

  //! True if an error has been thrown
  bool HasError() { return error_manager.HasError(); }
  //! Throw the exception that was pushed using PushError.
  //! Should only be called if HasError returns true
  void ThrowException();
  bool IsCancelled();

  bool TrySubmitInlineTask(const std::shared_ptr<Task>& task);

  //! Flush a thread context into the client context
  void Flush(ThreadContext& context);

  //! Reschedules a task that was blocked
  void RescheduleTask(std::shared_ptr<Task> task);

  //! Add the task to be rescheduled
  void AddToBeRescheduled(std::shared_ptr<Task>& task);

  //! Returns the progress of the pipelines
  idx_t GetPipelinesProgress(ProgressData& progress);

  void CompletePipeline() {
    if (++completed_pipelines == total_pipelines) {
      // The query just finished: wake an async driver parked on NO_TASKS so it
      // can observe completion instead of polling.
      NotifyFinished();
    }
  }
  ProducerToken& GetToken() { return *producer; }
  void AddEvent(std::shared_ptr<Event> event);

  void AddRecursiveCTE(PhysicalOperator& rec_cte) {
    recursive_ctes.emplace_back(rec_cte);
  }

  //! Whether or not the root of the pipeline is a result collector object
  bool HasResultCollector() {
    return physical_plan->type == PhysicalOperatorType::RESULT_COLLECTOR;
  }
  //! Whether or not the root of the pipeline is a streaming result collector
  //! object
  bool HasStreamingResultCollector();
  //! Returns the query result - can only be used if `HasResultCollector`
  //! returns true
  std::unique_ptr<QueryResult> GetResult();

  //! Returns true if all pipelines have been completed
  bool ExecutionIsFinished() {
    return completed_pipelines >= total_pipelines || HasError();
  }

  void RegisterTask() { executor_tasks++; }
  void UnregisterTask();
  void WakeWaiters();

  //! Set the buffer of the result this query produces. Called at submission,
  //! before execution starts
  void SetResultBuffer(std::shared_ptr<BufferedData> result_buffer_p);
  std::shared_ptr<BufferedData> GetResultBuffer();
  void SetCallerDrives(bool caller_drives_p) {
    caller_drives = caller_drives_p;
  }
  void SetDriverOnly(bool driver_only_p) { driver_only = driver_only_p; }

  const std::vector<std::shared_ptr<Pipeline>>& GetPipelines() const {
    return pipelines;
  }

  optional_ptr<ProgressVerifier> GetProgressVerifier() {
    return progress_verifier.get();
  }

 private:
  //! Whether the result sink waits on the consumer: a producer is parked for
  //! the retention decision, or for space that only a pop frees
  bool ResultCollectorIsBlocked();
  //! Whether this query's store can park a producer for the consumer at all. A
  //! store settled on retained never parks, so the retained hot path skips the
  //! readiness checks
  bool ResultStoreCanPark();
  //! Who wants to hear from this query: its driver, parked until there is
  //! something to do, or whoever asked to be told when the query ends. A driver
  //! learns of the end from ExecuteTask, so a query never has both
  enum class Listener : uint8_t {
    None,
    Driver,
    Finish,
  };

  //! Store the callback of the listener. Needs executor_lock
  void SetListener(Listener kind, std::function<void()> callback);
  //! Take the callback of the listener if it is of this kind. Needs
  //! executor_lock, to be released before the call
  std::function<void()> TakeListener(Listener kind);
  //! The query is over: call its listener, whatever its kind
  void NotifyFinished();
  void InitializeInternal(PhysicalOperator& physical_plan);

  struct DriverScope {
    explicit DriverScope(Executor& executor);
    ~DriverScope();

    Executor& executor;
  };

  void ScheduleEvents(
    std::span<const std::shared_ptr<MetaPipeline>> meta_pipelines);
  void ScheduleEventsInternal(ScheduleEventData& event_data);

  static void VerifyScheduledEvents(
    std::span<const std::shared_ptr<Event>> events);
  static void VerifyScheduledEventsInternal(
    const idx_t i, std::span<const std::reference_wrapper<Event>> vertices,
    std::vector<bool>& visited, std::vector<bool>& recursion_stack);

  bool NextExecutor();
  //! The state to report when this thread has no task to run
  QueryResultState IdleState(std::function<void()> on_reschedule_arg = {});
  //! Cancel all tasks and throw the recorded error
  void FailExecution();
  //! Advance to the next executor, or record and return FINISHED
  QueryResultState FinishExecution();

  std::shared_ptr<Pipeline> CreateChildPipeline(Pipeline& current,
                                                PhysicalOperator& op);

  void VerifyPipeline(Pipeline& pipeline);
  void VerifyPipelines();

 private:
  optional_ptr<PhysicalOperator> physical_plan;
  std::unique_ptr<PhysicalOperator> owned_plan;

  absl::Mutex executor_lock;
  //! All pipelines of the query plan
  std::vector<std::shared_ptr<Pipeline>> pipelines;
  //! The root pipelines of the query
  std::vector<std::shared_ptr<Pipeline>> root_pipelines;
  //! The recursive CTE's in this query plan
  std::vector<std::reference_wrapper<PhysicalOperator>> recursive_ctes;
  //! The pipeline executor for the root pipeline
  std::unique_ptr<PipelineExecutor> root_executor;
  //! The current root pipeline index
  idx_t root_pipeline_idx;
  //! The producer of this query
  std::unique_ptr<ProducerToken> producer;
  //! List of events
  std::vector<std::shared_ptr<Event>> events;
  //! The query profiler
  std::shared_ptr<QueryProfiler> profiler;
  //! Task error manager
  TaskErrorManager error_manager;
  std::unique_ptr<ProgressVerifier> progress_verifier;

  //! The amount of completed pipelines of the query
  std::atomic<idx_t> completed_pipelines;
  //! The total amount of pipelines in the query
  idx_t total_pipelines;
  //! Whether or not execution is cancelled
  bool cancelled;

  //! The last pending execution result (if any)
  QueryResultState execution_result;
  bool caller_drives = false;
  bool driver_only = false;
  Listener listener = Listener::None;
  //! The current task in process (if any)
  std::shared_ptr<Task> task;
  //! Driver-bypass slot (TrySubmitInlineTask). Own lock: submission happens
  //! under executor_lock (Initialize holds it across ScheduleEvents), so the
  //! slot lock must nest inside it, never the other way around.
  absl::Mutex inline_task_lock;
  std::shared_ptr<Task> inline_task;
  std::thread::id driver;

  //! Task that have been descheduled
  reference_map_t<Task, std::shared_ptr<Task>> to_be_rescheduled_tasks;
  reference_map_t<Task, std::shared_ptr<Task>> rescheduled_early;
  std::vector<std::shared_ptr<Task>> woken_after_cancel;

  //! Currently alive executor tasks
  std::atomic<idx_t> executor_tasks;
  //! Leaf lock for the result buffer slot. It must not share executor_lock,
  //! which is held while readiness is checked
  absl::Mutex result_buffer_lock;
  //! The buffer of the result this query produces, or null for a query that has
  //! none
  std::shared_ptr<BufferedData> result_buffer;

  //! The callback of the listener
  std::function<void()> on_wake;

  //! Total time blocked while waiting on tasks, in microseconds
  std::atomic<idx_t> blocked_thread_time;
};

}  // namespace duckdb
