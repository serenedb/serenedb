////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/parallel_for.hpp"

#include <algorithm>
#include <atomic>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/parallel/task_executor.hpp>

namespace irs {
namespace {

class DrainTask final : public duckdb::BaseExecutorTask {
 public:
  DrainTask(duckdb::TaskExecutor& executor, absl::FunctionRef<void()> drain)
    : BaseExecutorTask{executor}, _drain{drain} {}

  void ExecuteTask() final { _drain(); }

  std::string TaskType() const final { return "ParallelFor"; }

 private:
  absl::FunctionRef<void()> _drain;
};

}  // namespace

Workers QueryWorkers(duckdb::ClientContext& context) {
  return {
    .scheduler = duckdb::TaskScheduler::GetScheduler(context),
    .account = context.GetSchedulerAccount(),
    .width = static_cast<size_t>(duckdb::TaskScheduler::QueryThreads(context)),
  };
}

Workers IoWorkers(duckdb::DatabaseInstance& db) {
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(db);
  const auto async = static_cast<size_t>(scheduler.NumberOfAsyncThreads());
  if (async == 0) {
    return {
      .scheduler = scheduler,
      .width = static_cast<size_t>(scheduler.NumberOfThreads()),
    };
  }
  return {
    .scheduler = scheduler,
    .queue = duckdb::TaskSchedulerType::ASYNC,
    .width = async,
  };
}

void ParallelFor(const Workers& workers, size_t count,
                 absl::FunctionRef<void(size_t)> body) {
  const auto tasks = std::min(count, workers.width);
  if (tasks < 2) {
    for (size_t i = 0; i != count; ++i) {
      body(i);
    }
    return;
  }
  std::atomic<size_t> next = 0;
  const auto drain = [&] {
    for (auto i = next.fetch_add(1, std::memory_order_relaxed); i < count;
         i = next.fetch_add(1, std::memory_order_relaxed)) {
      try {
        body(i);
      } catch (...) {
        next.store(count, std::memory_order_relaxed);
        throw;
      }
    }
  };
  duckdb::TaskExecutor executor{workers.scheduler, workers.account,
                                workers.queue};
  for (size_t task = 0; task != tasks; ++task) {
    executor.ScheduleTask(duckdb::make_uniq<DrainTask>(executor, drain));
  }
  executor.WorkOnTasks();
}

}  // namespace irs
