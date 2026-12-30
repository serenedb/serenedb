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

#pragma once

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <memory>
#include <string>
#include <type_traits>

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

class ClientContext;

}  // namespace duckdb
namespace irs {

struct Workers {
  duckdb::TaskScheduler& scheduler;
  std::shared_ptr<duckdb::SchedulerAccount> account;
  duckdb::TaskSchedulerType queue = duckdb::TaskSchedulerType::REGULAR;
  size_t width = 1;
};

Workers QueryWorkers(duckdb::ClientContext& context);
Workers IoWorkers();

template<typename Body>
void RunBody(Body& body, size_t i, size_t worker) {
  if constexpr (std::is_invocable_v<Body&, size_t, size_t>) {
    body(i, worker);
  } else {
    body(i);
  }
}

template<typename Body>
class ParallelForTask final : public duckdb::BaseExecutorTask {
 public:
  ParallelForTask(duckdb::TaskExecutor& executor, std::atomic<size_t>& next,
                  size_t count, size_t worker, Body& body)
    : BaseExecutorTask{executor},
      _next{next},
      _count{count},
      _worker{worker},
      _body{body} {}

  duckdb::TaskExecutionResult ExecuteTaskStep() final try {
    const auto i = _next.fetch_add(1, std::memory_order_relaxed);
    if (i < _count) {
      RunBody(_body, i, _worker);
    }
    return i + 1 < _count ? duckdb::TaskExecutionResult::TASK_NOT_FINISHED
                          : duckdb::TaskExecutionResult::TASK_FINISHED;
  } catch (...) {
    _next.store(_count, std::memory_order_relaxed);
    throw;
  }

  std::string TaskType() const final { return "ParallelFor"; }

 private:
  std::atomic<size_t>& _next;
  size_t _count;
  size_t _worker;
  Body& _body;
};

template<typename Body>
void ParallelFor(const Workers& workers, size_t count, Body&& body) {
  const auto tasks = std::min(count, workers.width);
  if (tasks < 2) {
    for (size_t i = 0; i != count; ++i) {
      RunBody(body, i, 0);
    }
    return;
  }
  using Task = ParallelForTask<std::remove_reference_t<Body>>;
  std::atomic<size_t> next = 0;
  duckdb::TaskExecutor executor{workers.scheduler, workers.account,
                                workers.queue};
  for (size_t task = 0; task != tasks; ++task) {
    executor.ScheduleTask(
      std::make_unique<Task>(executor, next, count, task, body));
  }
  executor.WorkOnTasks();
}

template<typename Body>
void ParallelFor(duckdb::ClientContext& context, size_t count, Body&& body) {
  if (count == 1) {
    RunBody(body, 0, 0);
    return;
  }
  ParallelFor(QueryWorkers(context), count, body);
}

using Parallel =
  absl::FunctionRef<void(size_t count, absl::FunctionRef<void(size_t)> body)>;

inline void Serial(size_t count, absl::FunctionRef<void(size_t)> body) {
  for (size_t i = 0; i != count; ++i) {
    body(i);
  }
}

template<typename OnRange>
void ForEachRange(Parallel parallel, size_t count, size_t size,
                  OnRange&& on_range) {
  parallel((count + size - 1) / size, [&](size_t at) {
    const auto begin = at * size;
    on_range(begin, std::min(begin + size, count));
  });
}

inline auto On(duckdb::ClientContext& context) {
  return [&context](size_t count, absl::FunctionRef<void(size_t)> body) {
    ParallelFor(context, count, body);
  };
}

inline auto On(duckdb::ClientContext* context) {
  return [context](size_t count, absl::FunctionRef<void(size_t)> body) {
    if (context) {
      On (*context)(count, body);
    } else {
      Serial(count, body);
    }
  };
}

inline auto On(const Workers& workers) {
  return [&workers](size_t count, absl::FunctionRef<void(size_t)> body) {
    ParallelFor(workers, count, body);
  };
}

}  // namespace irs
