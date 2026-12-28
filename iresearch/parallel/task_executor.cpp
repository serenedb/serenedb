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

#include "iresearch/parallel/task_executor.hpp"

#include <absl/cleanup/cleanup.h>

#include <tuple>

#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/plan_uses.hpp"

namespace duckdb {

//! The wrapper the executor puts around every scheduled task
//! It owns the cancel check, the task notifier, the error handling and the task
//! accounting, so that none of those depend on what the task itself does
class TaskExecutorTask : public Task {
 public:
  TaskExecutorTask(TaskExecutor& executor,
                   std::unique_ptr<BaseExecutorTask> task_p)
    : executor(executor), task(std::move(task_p)) {}

 public:
  TaskExecutionResult Execute(TaskExecutionMode mode) override {
    absl::Cleanup finish = [&] {
      task.reset();
      executor.FinishTask();
    };
    if (executor.HasError() || executor.IsCancelled()) {
      // another task encountered an error, or the executor was cancelled -
      // retire without doing the work
      return RunGuarded([&] { task->Cancel(); },
                        "Unknown exception while cancelling a task");
    }
    TaskExecutionResult result;
    try {
      do {
        result = task->ExecuteTaskStep();
      } while (result == TaskExecutionResult::TASK_NOT_FINISHED &&
               !TaskScheduler::ShouldYield(mode));
    } catch (std::exception& ex) {
      executor.PushError(ErrorData(ex));
      return TaskExecutionResult::TASK_ERROR;
    } catch (...) {  // LCOV_EXCL_START
      executor.PushError(ErrorData("Unknown exception during task execution"));
      return TaskExecutionResult::TASK_ERROR;
    }  // LCOV_EXCL_STOP
    if (result == TaskExecutionResult::TASK_NOT_FINISHED) {
      // yielded under PROCESS_PARTIAL: the scheduler re-enqueues this wrapper,
      // keep the task's slot open
      std::move(finish).Cancel();
      return TaskExecutionResult::TASK_NOT_FINISHED;
    }
    D_ASSERT(result == TaskExecutionResult::TASK_FINISHED);
    return TaskExecutionResult::TASK_FINISHED;
  }

  void Deschedule() override {
    throw InternalException(
      "Tasks scheduled on a TaskExecutor cannot be descheduled");
  }

  void Reschedule(std::shared_ptr<Task>) override {
    throw InternalException(
      "Tasks scheduled on a TaskExecutor cannot be rescheduled");
  }

  std::string TaskType() const override { return task->TaskType(); }

  //! Retire a task that never made it into the queue, without touching the
  //! executor's accounting
  void Retire() {
    RunGuarded([&] { task->Cancel(); },
               "Unknown exception while cancelling a task");
  }

  //! Hands the task back to a caller that could not start it
  std::unique_ptr<BaseExecutorTask> Release() { return std::move(task); }

 private:
  template<typename FUNC>
  TaskExecutionResult RunGuarded(FUNC&& callback, const char* unknown_error) {
    try {
      callback();
    } catch (std::exception& ex) {
      executor.PushError(ErrorData(ex));
      return TaskExecutionResult::TASK_ERROR;
    } catch (...) {  // LCOV_EXCL_START
      executor.PushError(ErrorData(unknown_error));
      return TaskExecutionResult::TASK_ERROR;
    }  // LCOV_EXCL_STOP
    return TaskExecutionResult::TASK_FINISHED;
  }

 private:
  TaskExecutor& executor;
  std::unique_ptr<BaseExecutorTask> task;
};

TaskExecutor::TaskExecutor(TaskScheduler& scheduler, TaskSchedulerType type_p)
  : scheduler(scheduler), token(scheduler.CreateProducer()), type(type_p) {}

TaskExecutor::TaskExecutor(TaskScheduler& scheduler,
                           std::shared_ptr<SchedulerAccount> account,
                           TaskSchedulerType type_p)
  : scheduler(scheduler),
    token(scheduler.CreateProducer(std::move(account))),
    type(type_p) {}

TaskExecutor::TaskExecutor(ClientContext& context_p, TaskSchedulerType type_p)
  : scheduler(TaskScheduler::GetScheduler(context_p)),
    token(scheduler.CreateProducer(context_p.GetSchedulerAccount())),
    type(type_p == TaskSchedulerType::ASYNC
           ? TaskScheduler::QueryAsyncPool(context_p)
           : type_p) {
  context = context_p;
  if (context_p.uses) {
    context_p.uses->ReadsElsewhere();
  }
}

TaskExecutor::~TaskExecutor() {
  // tasks can still be queued if we unwound between scheduling them and
  // draining them they hold a reference to this executor, so they must not
  // outlive it
  try {
    CancelAndDrain();
  } catch (...) {  // NOLINT
  }
}

void TaskExecutor::PushError(ErrorData error) {
  error_manager.PushError(std::move(error));
}

bool TaskExecutor::HasError() { return error_manager.HasError(); }

void TaskExecutor::ThrowError() { error_manager.ThrowException(); }

ErrorData TaskExecutor::GetError() { return error_manager.GetError(); }

bool TaskExecutor::IsCancelled() const { return cancelled; }

void TaskExecutor::ScheduleTask(std::unique_ptr<BaseExecutorTask> task) {
  // wrap before taking ownership of a slot, so that a failure to allocate the
  // wrapper needs no rollback
  std::shared_ptr<TaskExecutorTask> scheduled_task;
  try {
    scheduled_task = std::make_shared<TaskExecutorTask>(*this, std::move(task));
  } catch (...) {
    // the wrapper never took the task, which still has to be told that it will
    // not run
    if (task) {
      try {
        task->Cancel();
      } catch (...) {  // NOLINT
      }
    }
    throw;
  }
  unfinished_tasks.fetch_add(1, std::memory_order_relaxed);
  try {
    // an executor without a query can outlive a change of the async threads, so
    // it picks the pool as it schedules
    const auto pool = type == TaskSchedulerType::ASYNC && !context &&
                          scheduler.NumberOfAsyncThreads() == 0
                        ? TaskSchedulerType::REGULAR
                        : type;
    // hold on to our own reference, so that a task that fails to queue can
    // still be retired
    std::shared_ptr<Task> queued = scheduled_task;
    scheduler.Enqueue(*token, &queued, 1, pool, false);
  } catch (...) {
    {
      const absl::MutexLock lock(token->producer_lock);
      // We failed to schedule the task, so we decrement the total number of
      // tasks, instead of incrementing completed tasks count.
      unfinished_tasks.fetch_sub(1, std::memory_order_release);
      token->producer_cv.SignalAll();
    }
    scheduled_task->Retire();
    throw;
  }
}

bool TaskExecutor::StartTask(std::unique_ptr<BaseExecutorTask>& task) {
  auto started = std::make_shared<TaskExecutorTask>(*this, std::move(task));
  unfinished_tasks.fetch_add(1, std::memory_order_relaxed);
  if (scheduler.StartBlockingTask(started)) {
    return true;
  }
  {
    const absl::MutexLock lock(token->producer_lock);
    unfinished_tasks.fetch_sub(1, std::memory_order_release);
    token->producer_cv.SignalAll();
  }
  task = started->Release();
  return false;
}

void TaskExecutor::ScheduleTask(std::unique_ptr<BaseExecutorTask> task,
                                idx_t limit) {
  D_ASSERT(limit != 0);
  DrainTasks(limit);
  ScheduleTask(std::move(task));
}

void TaskExecutor::FinishTask() {
  auto unfinished = unfinished_tasks.load(std::memory_order_relaxed);
  while (unfinished > 1 && unfinished < kEveryTaskIsAwaited) {
    if (unfinished_tasks.compare_exchange_weak(unfinished, unfinished - 1,
                                               std::memory_order_release,
                                               std::memory_order_relaxed)) {
      return;
    }
  }
  const absl::MutexLock lk(token->producer_lock);
  unfinished_tasks.fetch_sub(1, std::memory_order_release);
  token->producer_cv.SignalAll();
}

void TaskExecutor::WaitForProgress() {
  static constexpr auto WAIT = absl::Milliseconds(1);
  TaskScheduler::BlockingScope blocking;
  unfinished_tasks.fetch_or(kEveryTaskIsAwaited, std::memory_order_relaxed);
  absl::MutexLock lk(token->producer_lock);
  token->producer_cv.WaitWithTimeout(&token->producer_lock, WAIT);
}

void TaskExecutor::DrainTasks(idx_t limit) {
  // wait for all active tasks to finish, executing queued tasks on this thread
  // where possible
  if (limit != 1) {
    unfinished_tasks.fetch_or(kEveryTaskIsAwaited, std::memory_order_relaxed);
  }
  std::shared_ptr<Task> task_from_producer;
  while (true) {
    {
      absl::MutexLock lk(token->producer_lock);
      if (UnfinishedTasks() < limit) {
        break;
      }
      if (!scheduler.GetTaskFromProducerLocked(*token, task_from_producer)) {
        TaskScheduler::BlockingScope blocking;
        token->producer_cv.Wait(&token->producer_lock);
        continue;
      }
    }

    const auto res =
      task_from_producer->Execute(TaskExecutionMode::PROCESS_ALL);
    std::ignore = res;
    // PROCESS_ALL runs a task to completion, so a drain only ever sees a
    // finished or errored task
    D_ASSERT(res == TaskExecutionResult::TASK_FINISHED ||
             res == TaskExecutionResult::TASK_ERROR);
    task_from_producer.reset();
  }
}

void TaskExecutor::WorkOnTasks() {
  DrainTasks();

  // check if we ran into any errors while executing the tasks
  if (HasError()) {
    // throw the error
    ThrowError();
  }
}

bool TaskExecutor::WorkOnTasks(InterruptListeners* interrupts) {
  InterruptFlag interrupted(interrupts, token->producer_lock);
  std::shared_ptr<Task> task;
  while (true) {
    {
      absl::MutexLock lk(token->producer_lock);
      if (UnfinishedTasks() == 0) {
        break;
      }
      if (interrupted.Raised()) {
        return false;
      }
      if (!scheduler.GetTaskFromProducerLocked(*token, task)) {
        const auto epoch = token->epoch;
        const auto progressed =
          [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(token->producer_lock) {
            return UnfinishedTasks() == 0 || token->epoch != epoch ||
                   interrupted.Raised();
          };
        TaskScheduler::BlockingScope blocking;
        token->producer_lock.Await(absl::Condition(&progressed));
        continue;
      }
    }
    std::ignore = task->Execute(TaskExecutionMode::PROCESS_ALL);
    task.reset();
  }
  if (HasError()) {
    ThrowError();
  }
  return true;
}

void TaskExecutor::Join() { DrainTasks(); }

void TaskExecutor::CancelAndDrain() {
  // make tasks that have not started yet bail out instead of executing their
  // work
  cancelled = true;
  DrainTasks();
}

bool TaskExecutor::GetTask(std::shared_ptr<Task>& task) {
  return scheduler.GetTaskFromProducer(*token, task);
}

BaseExecutorTask::BaseExecutorTask(TaskExecutor& executor)
  : executor(executor) {}

TaskExecutor::JoinGuard::JoinGuard(TaskExecutor& executor)
  : executor(executor) {}

TaskExecutor::JoinGuard::~JoinGuard() {
  try {
    executor.WorkOnTasks();
  } catch (...) {  // NOLINT
  }
}

}  // namespace duckdb
