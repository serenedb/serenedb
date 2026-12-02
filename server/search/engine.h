////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/thread_annotations.h>
#include <absl/functional/function_ref.h>
#include <absl/status/status.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <memory>
#include <vector>
#include <yaclib/algo/wait_group.hpp>

#include "utils/drain_gate.h"

namespace sdb {

class Runtime;

namespace search {

class Store;

class SearchEngine;

const irs::Workers& BuildWorkers();

struct MergeWorkers {
  duckdb::shared_ptr<duckdb::SchedulerAccount> account;
  size_t threads = 1;
};

[[nodiscard]] MergeWorkers MergeWorkersOf(duckdb::ClientContext& context);

class MergeContexts final {
  struct Idle {
    duckdb::unique_ptr<duckdb::Connection> connection;
    duckdb::shared_ptr<duckdb::SchedulerAccount> account;
  };

 public:
  class [[nodiscard]] Lease {
   public:
    Lease(MergeContexts& pool, const MergeWorkers& workers);
    ~Lease();

    Lease(const Lease&) = delete;
    Lease& operator=(const Lease&) = delete;

    duckdb::ClientContext& operator*() const noexcept {
      return *_idle.connection->context;
    }

   private:
    MergeContexts& _pool;
    Idle _idle;
  };

  void Close();

 private:
  absl::Mutex _mutex;
  std::vector<Idle> _idle ABSL_GUARDED_BY(_mutex);
  bool _closed ABSL_GUARDED_BY(_mutex) = false;
};

class SearchEngine final {
 public:
  inline static SearchEngine* gInstance = nullptr;

  static uint32_t MaxAnnBuildWorkers() noexcept;
  static uint32_t MaxAnnWorkersPerBuild() noexcept {
    return std::clamp<uint32_t>(
      static_cast<uint32_t>(MaxConcurrentCompactions()), 1, 16);
  }

  static int MaxConcurrentCompactions() noexcept;

  explicit SearchEngine(Runtime& runtime);
  ~SearchEngine() { gInstance = nullptr; }

  void Start();
  void Stop();

  void StartTasks(const std::shared_ptr<Store>& store);

  bool IsStopping() const noexcept;

  irs::Workers BackgroundWorkers(size_t width) const noexcept {
    return {
      .scheduler = _build_workers.scheduler,
      .account = _build_workers.account,
      .queue = _build_workers.queue,
      .width = width,
    };
  }
  const irs::Workers& BuildWorkers() const noexcept { return _build_workers; }
  const irs::Workers& ManualWorkers() const noexcept { return _manual_workers; }
  void ParallelSnapshot(size_t count, absl::FunctionRef<void(size_t)> body);

  // Reserve / release one of the MaxConcurrentCompactions() slots. A fan-out
  // sub-task holds a slot only while CompactUnsafe runs.
  bool TryAcquireCompaction() noexcept {
    const int cap = MaxConcurrentCompactions();
    auto cur = _running_compactions.load(std::memory_order_relaxed);
    while (cur < cap) {
      if (_running_compactions.compare_exchange_weak(
            cur, cur + 1, std::memory_order_acq_rel,
            std::memory_order_relaxed)) {
        return true;
      }
    }
    return false;
  }
  void ReleaseCompaction() noexcept {
    _running_compactions.fetch_sub(1, std::memory_order_release);
  }

  uint32_t AcquireCompactionWorkers(uint32_t want, uint32_t held) noexcept {
    uint32_t grant = held == 0 ? 1U : 0U;
    while (grant < want && TryAcquireCompaction()) {
      ++grant;
    }
    return grant;
  }
  void ReleaseCompactionWorkers(uint32_t held) noexcept {
    for (uint32_t worker = 1; worker < held; ++worker) {
      ReleaseCompaction();
    }
  }

  // Free global slots right now. The coordinator throttles merge size when this
  // is low (occupancy backpressure) so the pool always drains.
  int FreeCompactionSlots() const noexcept {
    const int cur = _running_compactions.load(std::memory_order_acquire);
    return std::max(0, MaxConcurrentCompactions() - cur);
  }

  bool IsBackupActive() const noexcept { return _maintenance.IsClosed(); }
  utils::DrainGate& Maintenance() noexcept { return _maintenance; }

  MergeWorkers BackgroundMerges() const noexcept {
    return {
      .account = _merge_account,
      .threads = _build_workers.scheduler.NumberOfThreads(),
    };
  }
  MergeContexts& Merges() noexcept { return _merges; }

 private:
  Runtime& _runtime;
  irs::Workers _build_workers;
  irs::Workers _manual_workers;
  duckdb::shared_ptr<duckdb::SchedulerAccount> _merge_account;
  MergeContexts _merges;
  utils::DrainGate _maintenance;
  std::atomic<int> _running_compactions{0};
  // Live loop futures plus one baseline token held for the engine's lifetime:
  // loops come and go with CREATE/DROP, and a transient zero would complete the
  // group for good. Stop() Done()s the token, then Waits.
  yaclib::WaitGroup<> _loops{1};
};

inline SearchEngine& GetSearchEngine() { return *SearchEngine::gInstance; }

inline bool IsBackupActive() noexcept {
  return GetSearchEngine().IsBackupActive();
}

inline utils::DrainGate::Pass ClaimMaintenance() noexcept {
  return GetSearchEngine().Maintenance().TryEnter();
}

inline absl::Status BackupInProgressError() {
  return absl::UnavailableError("a backup is in progress");
}

class [[nodiscard]] ManualCompactionSlot {
 public:
  ManualCompactionSlot() noexcept;
  ~ManualCompactionSlot();

  ManualCompactionSlot(const ManualCompactionSlot&) = delete;
  ManualCompactionSlot& operator=(const ManualCompactionSlot&) = delete;

  const irs::Workers& BuildWorkers() const noexcept;

 private:
  bool _held;
};

}  // namespace search
}  // namespace sdb
