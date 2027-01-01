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

#include "server/execution/pipeline/executor_task.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/lru_cache.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/execution/thread_context.hpp"

namespace duckdb {

ExecutorTask::ExecutorTask(Executor& executor_p, std::shared_ptr<Event> event_p)
  : executor(executor_p), event(std::move(event_p)) {
  executor.RegisterTask();
}

ExecutorTask::ExecutorTask(ClientContext& context_p,
                           std::shared_ptr<Event> event_p,
                           const PhysicalOperator& op_p)
  : executor(Executor::Get(context_p)), event(std::move(event_p)), op(&op_p) {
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

void ExecutorTask::Reschedule(std::shared_ptr<Task> self) {
  executor.RescheduleTask(std::move(self));
}

TaskExecutionResult ExecutorTask::Execute(TaskExecutionMode mode) {
  gStatement = executor.context.GetLogger().Statement();
  gBudget = &executor.context.memory->budget;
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
  } catch (...) {
    executor.PushError(irs::pg::ToSqlError(std::current_exception()));
  }
  return TaskExecutionResult::TASK_ERROR;
}

}  // namespace duckdb
