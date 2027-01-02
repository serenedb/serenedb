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

#include <absl/cleanup/cleanup.h>

#include <atomic>
#include <cstdint>
#include <utility>

#include "iresearch/parallel/task_scheduler.hpp"

namespace irs {

class BlockingOnce {
 public:
  bool Done() const noexcept {
    return _state.load(std::memory_order_acquire) == kDone;
  }

  template<typename F>
  [[nodiscard]] bool TryCall(F&& f) {
    auto state = _state.load(std::memory_order_acquire);
    if (state != kIdle || !_state.compare_exchange_strong(
                            state, kRunning, std::memory_order_acq_rel)) {
      return state == kDone;
    }
    absl::Cleanup reset = [&] {
      _state.store(kIdle, std::memory_order_release);
      _state.notify_all();
    };
    f();
    std::move(reset).Cancel();
    _state.store(kDone, std::memory_order_release);
    _state.notify_all();
    return true;
  }

  template<typename F>
  void Call(F&& f) {
    while (!TryCall(f)) {
      const bool first = _waiters.fetch_add(1, std::memory_order_relaxed) == 0;
      {
        const duckdb::TaskScheduler::BlockingScope blocking{first};
        _state.wait(kRunning, std::memory_order_acquire);
      }
      _waiters.fetch_sub(1, std::memory_order_relaxed);
    }
  }

  void Reset() noexcept { _state.store(kIdle, std::memory_order_release); }

 private:
  static constexpr uint8_t kIdle = 0;
  static constexpr uint8_t kRunning = 1;
  static constexpr uint8_t kDone = 2;

  std::atomic_uint8_t _state{kIdle};
  std::atomic_uint32_t _waiters{0};
};

}  // namespace irs
