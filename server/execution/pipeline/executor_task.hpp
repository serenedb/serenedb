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

#include "iresearch/parallel/task.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class Event;
class PhysicalOperator;
class ThreadContext;

//! Execute a task within an executor, including exception handling
//! This should be used within queries
class ExecutorTask : public Task {
 public:
  ExecutorTask(Executor& executor, std::shared_ptr<Event> event);
  ExecutorTask(ClientContext& context, std::shared_ptr<Event> event,
               const PhysicalOperator& op);
  ~ExecutorTask() override;

 public:
  void Deschedule() override;
  void Reschedule(std::shared_ptr<Task> self) override;

 public:
  Executor& executor;
  std::shared_ptr<Event> event;
  std::unique_ptr<ThreadContext> thread_context;
  optional_ptr<const PhysicalOperator> op;

 private:
  ClientContext& context;

 public:
  virtual TaskExecutionResult ExecuteTask(TaskExecutionMode mode) = 0;
  TaskExecutionResult Execute(TaskExecutionMode mode) override;
};

}  // namespace duckdb
