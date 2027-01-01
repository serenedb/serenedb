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

#include <queue>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

template<typename TASK>
class BatchTaskManager {
 public:
  void AddTask(std::unique_ptr<TASK> task) {
    absl::MutexLock l(task_lock);
    task_queue.push(std::move(task));
  }

  std::unique_ptr<TASK> GetTask() {
    absl::MutexLock l(task_lock);
    if (task_queue.empty()) {
      return nullptr;
    }
    auto entry = std::move(task_queue.front());
    task_queue.pop();
    return entry;
  }

  idx_t TaskCount() {
    absl::MutexLock l(task_lock);
    return task_queue.size();
  }

 private:
  absl::Mutex task_lock;
  //! The task queue for the batch copy to file
  std::queue<std::unique_ptr<TASK>> task_queue;
};

}  // namespace duckdb
