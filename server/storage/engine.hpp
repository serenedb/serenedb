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

#include <cstddef>
#include "server/session/client_context.hpp"
#include "server/session/connection.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include <memory>
#include <vector>
#include <yaclib/algo/wait_group.hpp>

namespace irs {

class Runtime;

}  // namespace irs
namespace sdb {
namespace search {

class Store;

class SearchEngine;

const irs::Workers& BuildWorkers();
irs::Workers QueryWorkers(duckdb::ClientContext& context);

inline auto On(duckdb::ClientContext& context) {
  return [&context](size_t count, absl::FunctionRef<void(size_t)> body) {
    irs::ParallelFor(QueryWorkers(context), count, body);
  };
}

struct MergeWorkers {
  std::shared_ptr<duckdb::SchedulerAccount> account;
  size_t threads = 1;
};

[[nodiscard]] MergeWorkers MergeWorkersOf(duckdb::ClientContext& context);

class MergeContexts final {
  struct Idle {
    std::unique_ptr<duckdb::Connection> connection;
    std::shared_ptr<duckdb::SchedulerAccount> account;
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

  explicit SearchEngine(irs::Runtime& runtime);
  ~SearchEngine() {
    if (gInstance == this) {
      gInstance = nullptr;
    }
  }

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
  void ParallelSnapshot(size_t count, absl::FunctionRef<void(size_t)> body);

  MergeWorkers BackgroundMerges() const;
  MergeContexts& Merges() noexcept { return _merges; }

  [[nodiscard]] bool EnterMerge();
  void LeaveMerge() noexcept;

 private:
  irs::Runtime& _runtime;
  irs::Workers _build_workers;
  std::shared_ptr<duckdb::SchedulerAccount> _merge_account;
  MergeContexts _merges;
  absl::Mutex _merging_mutex;
  size_t _merging ABSL_GUARDED_BY(_merging_mutex) = 0;
  bool _merging_closed ABSL_GUARDED_BY(_merging_mutex) = false;
  yaclib::WaitGroup<> _loops{1};
};

inline SearchEngine& GetSearchEngine() { return *SearchEngine::gInstance; }

}  // namespace search
}  // namespace sdb
