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

#pragma once

#include <memory>
#include <vector>

#include "iresearch/common/enums/operator_result_type.hpp"
#include "iresearch/common/enums/task_scheduler_type.hpp"
#include "iresearch/execution/physical_table_scan_enum.hpp"

namespace duckdb {

class DataChunk;
class InterruptState;
class TaskExecutor;
class Executor;

enum class AsyncResultsExecutionMode : uint8_t {
  SYNCHRONOUS,    //! BLOCKED should not bubble up, and they should be executed
                  //! synchronously
  TASK_EXECUTOR,  //! BLOCKED is allowed
};

class AsyncTask {
 public:
  virtual ~AsyncTask() = default;
  virtual void Execute() = 0;
  //! The number of bytes this task reads, when known (used to budget I/O
  //! scheduled ahead by the read-ahead)
  virtual idx_t GetIOSize() const { return 0; }
};

class AsyncResult {
  explicit AsyncResult(AsyncResultType t);

 public:
  AsyncResult() = default;
  AsyncResult(AsyncResult&&) = default;
  AsyncResult(SourceResultType t);  // NOLINT
  explicit AsyncResult(
    std::vector<std::unique_ptr<AsyncTask>>&& task,
    TaskSchedulerType pool_type = TaskSchedulerType::REGULAR);
  AsyncResult& operator=(SourceResultType t);
  AsyncResult& operator=(AsyncResultType t);
  AsyncResult& operator=(AsyncResult&&) noexcept = default;
  //! Schedule held async_tasks into the Executor, eventually unblocking
  //! InterruptState needs to be called with non-empty async_tasks and from
  //! BLOCKED state, will empty the async_tasks and transform into INVALID
  void ScheduleTasks(InterruptState& interrupt_state, Executor& executor);
  //! Execute tasks synchronously at callsite
  //! needs to be called with non-empty async_tasks and from BLOCKED state, will
  //! empty the async_tasks and transform into HAVE_MORE_OUTPUT
  void ExecuteTasksSynchronously();

  static AsyncResultType GetAsyncResultType(SourceResultType s);
  //! Wraps tasks into a BLOCKED result, or HAVE_MORE_OUTPUT when there are none
  static AsyncResult FromTasks(
    std::vector<std::unique_ptr<AsyncTask>>&& tasks,
    TaskSchedulerType pool_type = TaskSchedulerType::REGULAR);
  //! FINISHED when the chunk is empty, HAVE_MORE_OUTPUT otherwise
  static AsyncResult FromChunk(const DataChunk& chunk);
  //! Maps a non-BLOCKED result to a SourceResultType, IMPLICIT resolves through
  //! the chunk size
  static SourceResultType GetSourceResultType(AsyncResultType type,
                                              idx_t chunk_size);

  //! Check whether there are tasks associated
  bool HasTasks() const;
  AsyncResultType GetResultType() const;
  //! Extract associated tasks, moving them away, will empty async_tasks and
  //! transform to INVALID
  std::vector<std::unique_ptr<AsyncTask>>&& ExtractAsyncTasks();

#ifdef DUCKDB_DEBUG_ASYNC_SINK_SOURCE
  //! Randomly generate a BLOCKED test result, returns false if no test tasks
  //! were generated
  static bool TryGenerateTestResult(AsyncResult& result);
#endif

  static AsyncResultsExecutionMode ConvertToAsyncResultExecutionMode(
    const PhysicalTableScanExecutionStrategy& execution_mode);

 private:
  AsyncResultType result_type{AsyncResultType::INVALID};
  //! The thread pool that the async_tasks are scheduled onto when BLOCKED
  TaskSchedulerType pool_type{TaskSchedulerType::REGULAR};
  std::vector<std::unique_ptr<AsyncTask>> async_tasks{};
};

}  // namespace duckdb
