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

#include <absl/functional/function_ref.h>
#include <absl/status/status.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <iresearch/utils/parallel_for.hpp>
#include <memory>
#include <yaclib/algo/wait_group.hpp>

namespace irs {

class Runtime;

}  // namespace irs
namespace sdb {
namespace search {

class Store;

class SearchEngine;

const irs::Workers& BuildWorkers();

class SearchEngine final {
 public:
  inline static SearchEngine* gInstance = nullptr;
  inline static std::atomic<uint32_t> gCompactionThreads{0};

  static uint32_t MaxAnnBuildWorkers() noexcept;
  static uint32_t MaxAnnWorkersPerBuild() noexcept {
    return std::clamp<uint32_t>(
      static_cast<uint32_t>(DefaultConcurrentCompactions()), 1, 16);
  }

  static int DefaultConcurrentCompactions() noexcept;
  static int MaxConcurrentCompactions() noexcept {
    const auto set = gCompactionThreads.load(std::memory_order_relaxed);
    return set != 0 ? static_cast<int>(set) : DefaultConcurrentCompactions();
  }
  static void SetConcurrentCompactions(uint32_t count) noexcept {
    gCompactionThreads.store(count, std::memory_order_relaxed);
  }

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

 private:
  irs::Runtime& _runtime;
  irs::Workers _build_workers;
  irs::Workers _manual_workers;
  std::atomic<int> _running_compactions{0};
  // Live loop futures plus one baseline token held for the engine's lifetime:
  // loops come and go with CREATE/DROP, and a transient zero would complete the
  // group for good. Stop() Done()s the token, then Waits.
  yaclib::WaitGroup<> _loops{1};
};

inline SearchEngine& GetSearchEngine() { return *SearchEngine::gInstance; }

class [[nodiscard]] ManualCompactionSlot {
 public:
  explicit ManualCompactionSlot(SearchEngine& engine) noexcept;
  ~ManualCompactionSlot();

  ManualCompactionSlot(const ManualCompactionSlot&) = delete;
  ManualCompactionSlot& operator=(const ManualCompactionSlot&) = delete;

  const irs::Workers& BuildWorkers() const noexcept;

 private:
  SearchEngine& _engine;
  bool _held;
};

}  // namespace search
}  // namespace sdb
