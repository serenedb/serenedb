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

#include <array>
#include <limits>
#include <vector>

#include "iresearch/parallel/task_scheduler_token.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/utils/system/time_point.hpp"

namespace duckdb {

class Task;

class TaskSchedulerQueue {
 public:
  static constexpr idx_t NO_TOP = std::numeric_limits<uint32_t>::max();
  static constexpr int64_t TURN_NANOS = 10000000;

  TaskSchedulerQueue() {}
  ~TaskSchedulerQueue();

 public:
  bool Enqueue(ProducerToken& token, std::shared_ptr<Task>* tasks, idx_t count,
               bool keep_claim);
  void Publish(SchedulerAccount& account);
  bool Dequeue(SchedulerAccount& account, std::shared_ptr<Task>& task);
  bool DequeueFromProducer(ProducerToken& token, std::shared_ptr<Task>& task);
  void Charge(SchedulerAccount& account, int64_t used_nanos) {
    account.vruntime.fetch_add(used_nanos, std::memory_order_relaxed);
  }
  int64_t Settle(SchedulerAccount& account);
  bool HasListed() const;
  bool IsOutdated(idx_t workers) const;
  bool HasArrivals() const;
  bool TakeArrival();
  void Arrived() { arrivals_leaving.fetch_sub(1, std::memory_order_relaxed); }
  void MoveFloor(idx_t slots) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  std::shared_ptr<SchedulerAccount> Select()
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void Refresh(idx_t slots) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  bool Leave(SchedulerAccount& account);
  bool Unclaim(SchedulerAccount& account);
  void Detach(SchedulerAccount& account);
  void Attach(SchedulerAccount& account);
  idx_t GetTaskCountForProducer(ProducerToken& token) const;
  void Forget(SchedulerAccount& account);

  uint64_t Top() const { return top.load(std::memory_order_acquire); }

  const SchedulerAccount* TopAccount() const {
    return top_account.load(std::memory_order_relaxed);
  }

  int64_t TopKey() const { return top_key.load(std::memory_order_relaxed); }

  int64_t Floor() const { return floor.load(std::memory_order_relaxed); }

  bool Reserve(uint64_t expected) {
    return top.compare_exchange_strong(expected, expected + 1,
                                       std::memory_order_relaxed);
  }

  bool HasQueuedTasks() const {
    return queued.load(std::memory_order_seq_cst) > 0;
  }

  idx_t GetTasksInQueue() const {
    return NumericCast<idx_t>(
      std::max<int64_t>(queued.load(std::memory_order_relaxed), 0));
  }

  bool Selecting() const { return selecting.load(std::memory_order_seq_cst); }

  absl::Mutex lock;
  std::atomic<bool> selecting{false};

 private:
  struct Level {
    static constexpr idx_t SLOTS = 128;
    static constexpr idx_t OVERFLOW_BUCKET = SLOTS;
    static constexpr idx_t BELOW_BUCKET = SLOTS + 1;
    static constexpr int64_t SLOT_NANOS = 100000;

    struct Bucket {
      SchedulerAccount* head = nullptr;
      SchedulerAccount* tail = nullptr;
    };

    std::array<Bucket, SLOTS + 2> buckets;
    uint64_t occupied[2] = {0, 0};
    int64_t base_slot = 0;
    idx_t size = 0;

    optional_ptr<SchedulerAccount> Top();
    void Push(SchedulerAccount& account);
    void Remove(SchedulerAccount& account);
    void Advance(int64_t vruntime);

   private:
    idx_t Position(int64_t key) const;
    idx_t FirstOccupied(idx_t from, idx_t to) const;
  };

  optional_ptr<SchedulerAccount> First() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void Push(SchedulerAccount& account) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void Remove(SchedulerAccount& account) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void Place(SchedulerAccount& account) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  bool Unlist(SchedulerAccount& account);
  void DrainInbox() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void DrainRekeys() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void List(std::shared_ptr<SchedulerAccount> account)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void Rekey(SchedulerAccount& account);
  void MarkArriving(SchedulerAccount& account);
  void Serve(SchedulerAccount& account);
  void PublishTop() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);

  std::vector<std::unique_ptr<Level>> levels ABSL_GUARDED_BY(lock);
  std::vector<uint64_t> occupied_levels ABSL_GUARDED_BY(lock);
  idx_t size ABSL_GUARDED_BY(lock) = 0;
  uint32_t generation ABSL_GUARDED_BY(lock) = 0;
  TimePoint floor_moved ABSL_GUARDED_BY(lock);
  std::atomic<uint64_t> top{NO_TOP};
  std::atomic<const SchedulerAccount*> top_account{nullptr};
  std::atomic<int64_t> top_key{0};
  std::atomic<int64_t> floor{0};
  std::atomic<SchedulerAccount*> inbox{nullptr};
  std::atomic<SchedulerAccount*> rekeys{nullptr};
  std::atomic<uint64_t> arrivals{0};
  std::atomic<uint64_t> arrivals_served{0};
  std::atomic<uint64_t> arrivals_leaving{0};
  std::atomic<idx_t> heap_size{0};
  std::atomic<int64_t> queued{0};
};

}  // namespace duckdb
