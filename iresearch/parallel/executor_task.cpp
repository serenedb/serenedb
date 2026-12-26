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

#include "iresearch/parallel/executor_task.hpp"

#include "iresearch/execution/executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/thread_context.hpp"

namespace duckdb {

ExecutorTask::ExecutorTask(Executor& executor_p, std::shared_ptr<Event> event_p)
  : executor(executor_p),
    event(std::move(event_p)),
    context(executor_p.context) {
  executor.RegisterTask();
}

ExecutorTask::ExecutorTask(ClientContext& context_p,
                           std::shared_ptr<Event> event_p,
                           const PhysicalOperator& op_p)
  : executor(Executor::Get(context_p)),
    event(std::move(event_p)),
    op(&op_p),
    context(context_p) {
  thread_context = std::make_unique<ThreadContext>(context_p);
  executor.RegisterTask();
}

ExecutorTask::~ExecutorTask() {
  if (thread_context) {
    executor.Flush(*thread_context);
  }
  thread_context.reset();
  event.reset();
  executor.UnregisterTask();
}

void ExecutorTask::Deschedule() {
  auto this_ptr = shared_from_this();
  executor.AddToBeRescheduled(this_ptr);
}

void ExecutorTask::Reschedule() {
  auto this_ptr = shared_from_this();
  executor.RescheduleTask(this_ptr);
}

TaskExecutionResult ExecutorTask::Execute(TaskExecutionMode mode) {
  try {
    if (thread_context) {
      TaskExecutionResult result;
      do {
        thread_context->profiler.StartOperator(op);
        result = ExecuteTask(mode);
        thread_context->profiler.EndOperator(nullptr);
        executor.Flush(*thread_context);
      } while (result == TaskExecutionResult::TASK_NOT_FINISHED &&
               !TaskScheduler::ShouldYield(mode));
      return result;
    } else {
      TaskExecutionResult result;
      do {
        result = ExecuteTask(mode);
      } while (result == TaskExecutionResult::TASK_NOT_FINISHED &&
               !TaskScheduler::ShouldYield(mode));
      return result;
    }
  } catch (std::exception& ex) {
    executor.PushError(ErrorData(ex));
  } catch (...) {  // LCOV_EXCL_START
    executor.PushError(ErrorData("Unknown exception in ExecutorTask::Execute"));
  }  // LCOV_EXCL_STOP
  return TaskExecutionResult::TASK_ERROR;
}

}  // namespace duckdb
