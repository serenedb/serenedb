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

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

template<typename ITERABLE>
class ParallelDestroyTask : public BaseExecutorTask {
  using ITERATOR = typename ITERABLE::iterator;

 public:
  ParallelDestroyTask(TaskExecutor& executor, ITERATOR begin_p, ITERATOR end_p)
    : BaseExecutorTask(executor), begin(begin_p), end(end_p) {}

  void ExecuteTask() override {
    for (auto entry = begin; entry != end; ++entry) {
      *entry = {};
    }
  }

  void Cancel() override {
    // Finish releasing the range before the executor reports this task as
    // complete.
    ExecuteTask();
  }

  static void Schedule(TaskScheduler& scheduler, ITERABLE& elements) {
    Schedule(scheduler, elements.begin(), elements.end(), elements.size());
  }

  //! The caller keeps the range stable until this call joins all scheduled
  //! tasks.
  static void Schedule(TaskScheduler& scheduler, ITERATOR begin, ITERATOR end,
                       idx_t max_tasks) {
    if (begin == end) {
      return;
    }
    D_ASSERT(max_tasks > 0);
    // This is used in destructors and is therefore not allowed to throw
    try {
      TaskExecutor executor(scheduler);
      const idx_t count = end - begin;
      const auto task_count = std::min(count, max_tasks);
      const auto batch_size = (count + task_count - 1) / task_count;
      for (idx_t offset = 0; offset < count; offset += batch_size) {
        executor.ScheduleTask(std::make_unique<ParallelDestroyTask>(
          executor, begin + offset,
          begin + std::min(count, offset + batch_size)));
      }
      executor.WorkOnTasks();
    } catch (...) {  // NOLINT
    }
  }

 private:
  ITERATOR begin;
  ITERATOR end;
};

}  // namespace duckdb
