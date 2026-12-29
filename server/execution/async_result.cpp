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

#include "server/execution/async_result.hpp"

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/execution/pipeline/executor_task.hpp"
#include "server/execution/scan/execution_strategy.hpp"
#include "server/session/log_types.hpp"

#ifdef DUCKDB_DEBUG_ASYNC_SINK_SOURCE
#include "server/execution/sleep_async_task.hpp"
#endif

namespace duckdb {

struct AsyncBatchCompletion {
  explicit AsyncBatchCompletion(idx_t size)
    : counter(size), callback_sent(false) {}

  bool IterateAndCheckCounter() {
    D_ASSERT(counter.load() > 0);
    idx_t post_decreast = --counter;
    return (post_decreast == 0);
  }

  bool MarkCallbackSent() {
    bool expected = false;
    return callback_sent.compare_exchange_strong(expected, true);
  }

 private:
  std::atomic<idx_t> counter;
  std::atomic<bool> callback_sent;
};

class AsyncExecutionTask : public ExecutorTask {
  enum class CompletionSignal {
    BATCH_FINISHED,
    BATCH_ERRORED,
  };

 public:
  AsyncExecutionTask(Executor& executor,
                     std::unique_ptr<AsyncTask>&& async_task,
                     InterruptState& interrupt_state,
                     std::shared_ptr<AsyncBatchCompletion> completion)
    : ExecutorTask(executor, nullptr),
      async_task(std::move(async_task)),
      interrupt_state(interrupt_state),
      completion(std::move(completion)) {}
  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
    try {
      async_task->Execute();
    } catch (...) {
      SignalCompletion(CompletionSignal::BATCH_ERRORED);
      throw;
    }
    SignalCompletion(CompletionSignal::BATCH_FINISHED);
    return TaskExecutionResult::TASK_FINISHED;
  }

  std::string TaskType() const override { return "AsyncTask"; }

 private:
  void SignalCompletion(CompletionSignal signal) {
    auto finished = completion->IterateAndCheckCounter();
    if ((signal == CompletionSignal::BATCH_ERRORED || finished)) {
      SendCallback();
    }
  }

  void SendCallback() {
    if (completion->MarkCallbackSent()) {
      interrupt_state.Callback();
    }
  }

  std::unique_ptr<AsyncTask> async_task;
  InterruptState interrupt_state;
  std::shared_ptr<AsyncBatchCompletion> completion;
};

AsyncResult::AsyncResult(SourceResultType t)
  : AsyncResult(GetAsyncResultType(t)) {}

AsyncResult::AsyncResult(AsyncResultType t) : result_type(t) {
  if (result_type == AsyncResultType::BLOCKED) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "AsyncResult constructed with a BLOCKED state, do provide AsyncTasks"));
  }
}

AsyncResult::AsyncResult(std::vector<std::unique_ptr<AsyncTask>>&& tasks,
                         TaskSchedulerType pool_type_p)
  : result_type(AsyncResultType::BLOCKED),
    pool_type(pool_type_p),
    async_tasks(std::move(tasks)) {
  if (async_tasks.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("AsyncResult constructed from empty vector of tasks"));
  }
}

AsyncResult& AsyncResult::operator=(duckdb::SourceResultType t) {
  result_type = GetAsyncResultType(t);
  async_tasks.clear();
  return *this;
}

void AsyncResult::ScheduleTasks(InterruptState& interrupt_state,
                                Executor& executor) {
  if (result_type != AsyncResultType::BLOCKED) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("AsyncResult::ScheduleTasks called on non BLOCKED AsyncResult"));
  }

  if (async_tasks.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("AsyncResult::ScheduleTasks called with no available tasks"));
  }

  const auto target_pool = pool_type == TaskSchedulerType::ASYNC
                             ? TaskScheduler::QueryAsyncPool(executor.context)
                             : pool_type;
  DUCKDB_LOG(executor.context, AsyncTaskScheduleLogType,
             magic_enum::enum_name(target_pool), async_tasks.size());

  std::shared_ptr<AsyncBatchCompletion> completion =
    std::make_shared<AsyncBatchCompletion>(async_tasks.size());

  auto& scheduler = irs::Runtime::Get().Scheduler();
  for (auto& async_task : async_tasks) {
    auto task = std::make_unique<AsyncExecutionTask>(
      executor, std::move(async_task), interrupt_state, completion);
    scheduler.ScheduleTask(executor.GetToken(), std::move(task), target_pool);
  }

  async_tasks.clear();
  result_type = AsyncResultType::INVALID;
}

void AsyncResult::ExecuteTasksSynchronously() {
  if (result_type != AsyncResultType::BLOCKED) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("AsyncResult::ExecuteTasksSynchronously called on "
                            "non BLOCKED AsyncResult"));
  }

  if (async_tasks.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("AsyncResult::ExecuteTasksSynchronously called "
                            "with no available tasks"));
  }

  for (auto& async_task : async_tasks) {
    async_task->Execute();
  }

  async_tasks.clear();

  result_type = AsyncResultType::HAVE_MORE_OUTPUT;
}

AsyncResult AsyncResult::FromTasks(
  std::vector<std::unique_ptr<AsyncTask>>&& tasks,
  TaskSchedulerType pool_type) {
  if (tasks.empty()) {
    return AsyncResult(SourceResultType::HAVE_MORE_OUTPUT);
  }
  return AsyncResult(std::move(tasks), pool_type);
}

AsyncResult AsyncResult::FromChunk(const DataChunk& chunk) {
  return AsyncResult(chunk.size() == 0 ? SourceResultType::FINISHED
                                       : SourceResultType::HAVE_MORE_OUTPUT);
}

SourceResultType AsyncResult::GetSourceResultType(AsyncResultType type,
                                                  idx_t chunk_size) {
  switch (type) {
    case AsyncResultType::IMPLICIT:
      return chunk_size > 0 ? SourceResultType::HAVE_MORE_OUTPUT
                            : SourceResultType::FINISHED;
    case AsyncResultType::HAVE_MORE_OUTPUT:
      return SourceResultType::HAVE_MORE_OUTPUT;
    case AsyncResultType::FINISHED:
      return SourceResultType::FINISHED;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unexpected AsyncResultType ", magic_enum::enum_name(type),
                " in GetSourceResultType"));
  }
}

AsyncResultType AsyncResult::GetAsyncResultType(SourceResultType s) {
  switch (s) {
    case SourceResultType::HAVE_MORE_OUTPUT:
      return AsyncResultType::HAVE_MORE_OUTPUT;
    case SourceResultType::FINISHED:
      return AsyncResultType::FINISHED;
    case SourceResultType::BLOCKED:
      return AsyncResultType::BLOCKED;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("GetAsyncResultType has an unexpected input"));
}

bool AsyncResult::HasTasks() const {
  D_ASSERT(result_type != AsyncResultType::INVALID);
  // a BLOCKED result without tasks is a parked function: it registered its own
  // wake-up
  if (async_tasks.empty()) {
    return false;
  }
  D_ASSERT(result_type == AsyncResultType::BLOCKED);
  return true;
}

#ifdef DUCKDB_DEBUG_ASYNC_SINK_SOURCE
bool AsyncResult::TryGenerateTestResult(AsyncResult& result) {
  std::vector<std::unique_ptr<AsyncTask>> tasks;
  auto random_number = rand() % 16;
  switch (random_number) {
    case 0:
      tasks.push_back(std::make_unique<SleepAsyncTask>(rand() % 32));
      tasks.push_back(std::make_unique<SleepAsyncTask>(rand() % 32));
      tasks.push_back(std::make_unique<SleepAsyncTask>(rand() % 32));
      tasks.push_back(std::make_unique<SleepAsyncTask>(rand() % 32));
      tasks.push_back(std::make_unique<SleepAsyncTask>(rand() % 32));
      tasks.push_back(std::make_unique<SleepAsyncTask>(rand() % 32));
      tasks.push_back(std::make_unique<SleepAsyncTask>(rand() % 32));
      tasks.push_back(std::make_unique<SleepAsyncTask>(rand() % 32));
#ifndef AVOID_DUCKDB_DEBUG_ASYNC_THROW
    case 1:
      tasks.push_back(std::make_unique<ThrowAsyncTask>(rand() % 32));
#endif
    default:
      break;
  }
  if (tasks.empty()) {
    return false;
  }
  result = AsyncResult(std::move(tasks));
  return true;
}
#endif

AsyncResultsExecutionMode AsyncResult::ConvertToAsyncResultExecutionMode(
  const PhysicalTableScanExecutionStrategy& execution_mode) {
  switch (execution_mode) {
    case PhysicalTableScanExecutionStrategy::DEFAULT:
      return AsyncResultsExecutionMode::TASK_EXECUTOR;
    case PhysicalTableScanExecutionStrategy::SYNCHRONOUS:
      return AsyncResultsExecutionMode::SYNCHRONOUS;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG(
      "ConvertToAsyncResultExecutionMode passed an unexpected execution_mode"));
}

}  // namespace duckdb
