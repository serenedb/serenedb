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

#include <absl/base/thread_annotations.h>
#include <absl/functional/any_invocable.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <memory>
#include <vector>

#include "iresearch/common/typedefs.hpp"

namespace duckdb {

class TaskScheduler;

class TaskSchedulerPool final {
 public:
  TaskSchedulerPool();
  ~TaskSchedulerPool();

  idx_t NumberOfThreads() const noexcept { return _current; }
  void SetThreads(idx_t count, idx_t external);
  void RelaunchThreads(TaskScheduler& scheduler);
  void Join(TaskScheduler& scheduler);
  bool SpawnSpare(TaskScheduler& scheduler);

 private:
  struct Worker;
  using Workers = std::vector<std::unique_ptr<Worker>>;

  static std::unique_ptr<Worker> Launch(absl::AnyInvocable<void(Worker&)> run);
  static void Reap(Workers& workers);
  void Resize(TaskScheduler& scheduler, idx_t count)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool Rest(TaskScheduler& scheduler, Worker& spare);
  void StopSpares(TaskScheduler& scheduler);

  std::atomic<idx_t> _current{1};
  absl::Mutex _mutex;
  idx_t _requested ABSL_GUARDED_BY(_mutex) = 0;
  idx_t _external ABSL_GUARDED_BY(_mutex) = 0;
  Workers _workers ABSL_GUARDED_BY(_mutex);
  Workers _leaving ABSL_GUARDED_BY(_mutex);
  absl::Mutex _spare_mutex;
  bool _spares_stopped ABSL_GUARDED_BY(_spare_mutex) = false;
  Workers _spares ABSL_GUARDED_BY(_spare_mutex);
  std::vector<Worker*> _resting ABSL_GUARDED_BY(_spare_mutex);
};

}  // namespace duckdb
