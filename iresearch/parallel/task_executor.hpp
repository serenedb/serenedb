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

#include <vector>

#include "iresearch/parallel/task.hpp"
#include "iresearch/parallel/task_error_manager.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/task_scheduler_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class TaskExecutor;
class TaskExecutorTask;

//! A unit of work scheduled on a TaskExecutor
//! Deliberately not a Task: it cannot be handed to the TaskScheduler directly,
//! it cannot be descheduled or rescheduled, and it cannot report partial
//! progress. The executor wraps it and owns cancellation, error handling and
//! task accounting, so implementations only have to describe their work.
class BaseExecutorTask {
 public:
  explicit BaseExecutorTask(TaskExecutor& executor) : executor(executor) {}
  virtual ~BaseExecutorTask() = default;

 public:
  //! Perform the task's work in one call - throwing is allowed, the executor
  //! captures the error and cancels the other tasks. Run-to-completion tasks
  //! override this.
  virtual void ExecuteTask() {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("BaseExecutorTask::ExecuteTask was not implemented"));
  }
  //! Perform one unit of work, returning TASK_NOT_FINISHED while more remains
  //! and TASK_FINISHED when done. Incremental tasks override this instead of
  //! ExecuteTask; the default runs the whole task in one call. The executor
  //! loops this to completion while draining, and calls it once per turn on a
  //! background thread so the task yields cooperatively. The mode never reaches
  //! the task: the wrapper owns the loop.
  virtual TaskExecutionResult ExecuteTaskStep() {
    ExecuteTask();
    return TaskExecutionResult::TASK_FINISHED;
  }
  //! Called instead of ExecuteTask when the task is retired without running its
  //! work, because another task errored, because the executor was cancelled, or
  //! because the task could not be queued at all. Exactly one of ExecuteTask or
  //! Cancel runs for every task passed to TaskExecutor::ScheduleTask. Anything
  //! a waiter watches must change on every exit path, or that waiter never
  //! wakes up. Either settle it here as well as in ExecuteTask, or settle it in
  //! the destructor, which also covers a task that was constructed but never
  //! scheduled. A destructor settle runs after the executor has already counted
  //! the task as finished, so it must not be something a drain is expected to
  //! observe.
  virtual void Cancel() {}
  virtual std::string TaskType() const { return "UnnamedTask"; }

 protected:
  TaskExecutor& executor;
};

//! The TaskExecutor is a helper class that enables parallel scheduling and
//! execution of tasks
class TaskExecutor {
 public:
  explicit TaskExecutor(ClientContext& context,
                        TaskSchedulerType type = TaskSchedulerType::REGULAR);
  explicit TaskExecutor(TaskScheduler& scheduler,
                        TaskSchedulerType type = TaskSchedulerType::REGULAR);
  TaskExecutor(TaskScheduler& scheduler,
               std::shared_ptr<SchedulerAccount> account,
               TaskSchedulerType type = TaskSchedulerType::REGULAR);
  ~TaskExecutor();

  //! Push an error into the TaskExecutor
  void PushError(irs::pg::SqlErrorData error) {
    error_manager.PushError(std::move(error));
  }
  //! Whether or not any task has encountered an error
  bool HasError() { return error_manager.HasError(); }
  //! Throw an error that was encountered during execution (if HasError() is
  //! true)
  [[noreturn]] void ThrowError() { error_manager.ThrowException(); }
  //! Get the first error that was encountered during execution (if HasError()
  //! is true)
  irs::pg::SqlErrorData GetError() { return error_manager.GetError(); }
  //! Whether the executor has been cancelled
  bool IsCancelled() const { return cancelled; }

  //! Schedule a new task
  void ScheduleTask(std::unique_ptr<BaseExecutorTask> task);
  //! Schedule a new task once fewer than [limit] of the executor's tasks are
  //! unfinished. While it waits, the caller works on the executor's queued
  //! tasks itself, so the limit holds whatever the number of worker threads.
  //! Threads that schedule at once can overshoot it by one task each
  void ScheduleTask(std::unique_ptr<BaseExecutorTask> task, idx_t limit);
  //! Runs [task], which a caller waits for, at once on a thread the scheduler
  //! starts for it outside the CPU slots. False, leaving [task] with the
  //! caller, when the scheduler has no thread for it
  bool StartTask(std::unique_ptr<BaseExecutorTask>& task);
  //! Schedule [function] as a task, held inside the task; with a [limit], as
  //! the overload above
  template<typename F>
  void ScheduleTask(F function, const char* task_type, idx_t limit = 0) {
    auto task =
      std::make_unique<FunctionTask<F>>(*this, std::move(function), task_type);
    if (limit == 0) {
      ScheduleTask(std::move(task));
    } else {
      ScheduleTask(std::move(task), limit);
    }
  }

  //! Work on tasks until all tasks are finished. Throws an exception if any
  //! error occurred while executing the tasks.
  void WorkOnTasks() {
    DrainTasks();
    if (HasError()) {
      ThrowError();
    }
  }
  //! As WorkOnTasks, unless [interrupts] fire first: false then, and the tasks
  //! left go on
  bool WorkOnTasks(InterruptListeners* interrupts);
  //! Work on tasks until all tasks are finished. Cancels nothing and does not
  //! throw: an error stays recorded.
  void Join() { DrainTasks(); }
  //! Cancel tasks that have not started yet and work on tasks until all tasks
  //! are finished. Does not throw.
  void CancelAndDrain() {
    cancelled = true;
    DrainTasks();
  }

  //! Get a task - returns true if a task was found
  bool GetTask(std::shared_ptr<Task>& task) {
    return scheduler.GetTaskFromProducer(*token, task);
  }
  void WaitForProgress();

 public:
  //! Joins the executor when the scope is left, so that its tasks never outlive
  //! the state they reference. Only needed for an executor that outlives the
  //! scope scheduling onto it, where its own destructor is not the join. Errors
  //! are swallowed: the exception that is unwinding wins, and a recorded task
  //! error is still there.
  class JoinGuard {
   public:
    explicit JoinGuard(TaskExecutor& executor) : executor(executor) {}
    ~JoinGuard();

   private:
    TaskExecutor& executor;
  };

 private:
  template<typename F>
  class FunctionTask : public BaseExecutorTask {
   public:
    FunctionTask(TaskExecutor& executor, F function_p, const char* task_type_p)
      : BaseExecutorTask(executor),
        function(std::move(function_p)),
        task_type(task_type_p) {}
    void ExecuteTask() override { function(); }
    std::string TaskType() const override { return task_type; }

   private:
    F function;
    const char* task_type;
  };

  //! Work on tasks until fewer than [limit] of them are unfinished
  void DrainTasks(idx_t limit = 1);
  //! Label a task as finished - called by the wrapper the executor puts around
  //! every scheduled task
  void FinishTask();
  idx_t UnfinishedTasks() const {
    return unfinished_tasks.load(std::memory_order_acquire) &
           ~kEveryTaskIsAwaited;
  }

 private:
  friend class TaskExecutorTask;

  TaskScheduler& scheduler;
  TaskErrorManager error_manager;
  std::unique_ptr<ProducerToken> token;
  static constexpr idx_t kEveryTaskIsAwaited = idx_t{1} << 63;
  std::atomic<idx_t> unfinished_tasks = 0;
  std::atomic<bool> cancelled{false};
  const TaskSchedulerType type;
  optional_ptr<ClientContext> context;
};

}  // namespace duckdb
