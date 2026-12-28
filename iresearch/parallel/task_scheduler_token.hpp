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

#include <absl/synchronization/mutex.h>

#include <vector>

#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

// Forward declarations.
class Task;
class TaskScheduler;
class TaskSchedulerQueue;
struct ProducerToken;
struct SchedulerAccountTasks;
struct SchedulerProducerTasks;

enum class SchedulerClass : uint8_t {
  FOREGROUND,
  BACKGROUND,
  DRIVER,
};

class SchedulerAccount : public std::enable_shared_from_this<SchedulerAccount> {
 public:
  SchedulerAccount(TaskSchedulerQueue& queue, SchedulerClass scheduler_class);
  ~SchedulerAccount();

  InterruptListeners interrupts;

 private:
  friend class TaskSchedulerQueue;
  friend class TaskScheduler;
  friend struct ProducerToken;

  TaskSchedulerQueue& queue;
  std::unique_ptr<SchedulerAccountTasks> tasks;
  std::atomic<int64_t> queued_tasks{0};
  std::atomic<int64_t> queued_blocking{0};
  std::atomic<idx_t> bound{0};
  std::atomic<bool> listed{false};
  std::atomic<bool> claimed{false};
  std::atomic<bool> rekey_pending{false};
  std::atomic<bool> arriving{false};
  const SchedulerClass scheduler_class;
  std::shared_ptr<SchedulerAccount> inbox_self;
  SchedulerAccount* inbox_next = nullptr;
  std::shared_ptr<SchedulerAccount> rekey_self;
  SchedulerAccount* rekey_next = nullptr;
  std::atomic<int64_t> vruntime{0};
  int64_t key = 0;
  idx_t level = DConstants::INVALID_INDEX;
  idx_t heap_index = DConstants::INVALID_INDEX;
  SchedulerAccount* bucket_prev = nullptr;
  SchedulerAccount* bucket_next = nullptr;
};

struct ProducerToken {
 public:
  ProducerToken(TaskScheduler& scheduler,
                std::shared_ptr<SchedulerAccount> account);
  ~ProducerToken();

 public:
  absl::Mutex producer_lock;
  absl::CondVar producer_cv;
  idx_t epoch ABSL_GUARDED_BY(producer_lock) = 0;

 private:
  friend class TaskSchedulerQueue;
  friend class TaskScheduler;

  TaskScheduler& scheduler;
  std::shared_ptr<SchedulerAccount> account;
  std::unique_ptr<SchedulerProducerTasks> tasks;
};

}  // namespace duckdb
