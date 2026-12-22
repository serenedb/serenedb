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

#include "server/replication/worker_slots.hpp"

#include <absl/time/time.h>

#include <algorithm>
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/log/log.hpp"

#include "server/replication/settings.hpp"

namespace sdb::replication {
namespace {

void OutOfSlots() {
  SDB_WARN(REPLICATION,
           "out of logical replication worker slots; you might need to "
           "increase \"max_logical_replication_workers\"");
}

}  // namespace

WorkerSlots& WorkerSlots::Get() {
  static WorkerSlots slots;
  return slots;
}

WorkerSlots::WorkerSlots() : _limit{DefaultMaxLogicalReplicationWorkers()} {}

void WorkerSlots::SetLimit(uint32_t limit) {
  absl::MutexLock lock{&_mutex};
  _limit = limit;
}

bool WorkerSlots::Ready(const std::atomic<bool>& cancelled) const {
  return _used < _limit || cancelled.load(std::memory_order_acquire);
}

bool WorkerSlots::Acquire(const std::atomic<bool>& cancelled) {
  duckdb::TaskScheduler::BlockingScope blocking;
  absl::MutexLock lock{&_mutex};
  const auto ready = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    return Ready(cancelled);
  };
  while (!cancelled.load(std::memory_order_acquire)) {
    if (_used < _limit) {
      ++_used;
      return true;
    }
    OutOfSlots();
    _mutex.AwaitWithTimeout(absl::Condition(&ready),
                            absl::Milliseconds(std::max<int64_t>(
                              WalRetrieveRetryIntervalMillis(), 1)));
  }
  return false;
}

uint32_t WorkerSlots::TryAcquire(uint32_t wanted) {
  absl::MutexLock lock{&_mutex};
  const auto granted = std::min(wanted, _limit > _used ? _limit - _used : 0U);
  _used += granted;
  if (granted < wanted) {
    OutOfSlots();
  }
  return granted;
}

void WorkerSlots::Release(uint32_t count) {
  absl::MutexLock lock{&_mutex};
  _used -= count;
}

void WorkerSlots::Wake() { absl::MutexLock lock{&_mutex}; }

}  // namespace sdb::replication
