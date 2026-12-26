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

#include "iresearch/parallel/interrupt_listeners.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/thread_annotations.h>

#include <atomic>
#include <chrono>
#include <optional>
#include <vector>

#include "iresearch/common/constants.hpp"
#include "iresearch/common/time_point.hpp"
#include "iresearch/network/asio_ns.hpp"
#include "iresearch/runtime/async_runtime.hpp"

namespace duckdb {

struct InterruptListeners::State final
  : std::enable_shared_from_this<InterruptListeners::State> {
  bool Passed() const {
    const auto ticks = deadline.load(std::memory_order_relaxed);
    return ticks.IsValid() &&
           static_cast<idx_t>(TimePoint::Now()) >= ticks.GetIndex();
  }

  void Tell() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    for (auto* listener : listeners) {
      listener->Interrupted();
    }
  }

  void Arm() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    const auto ticks = deadline.load(std::memory_order_relaxed);
    if (!ticks.IsValid() || armed <= ticks.GetIndex()) {
      return;
    }
    armed = ticks.GetIndex();
    if (!timer) {
      timer.emplace(irs::AsyncRuntime::Get().IoPool().Next().Context());
    }
    timer->expires_after(std::chrono::nanoseconds(
      TimePoint::ToNanos(static_cast<int64_t>(armed) - TimePoint::Now())));
    timer->async_wait(
      [state = weak_from_this()](const asio_ns::error_code& canceled) {
        if (const auto self = canceled ? nullptr : state.lock()) {
          self->Ring();
        }
      });
  }

  void Ring() {
    absl::MutexLock guard(&lock);
    armed = DConstants::INVALID_INDEX;
    if (Passed()) {
      Tell();
    } else if (!listeners.empty()) {
      Arm();
    }
  }

  absl::Mutex lock;
  bool interrupted ABSL_GUARDED_BY(lock) = false;
  std::vector<InterruptListener*> listeners ABSL_GUARDED_BY(lock);
  std::atomic<optional_idx> deadline{};
  idx_t armed ABSL_GUARDED_BY(lock) = DConstants::INVALID_INDEX;
  std::optional<asio_ns::steady_timer> timer ABSL_GUARDED_BY(lock);
};

InterruptListeners::InterruptListeners() : state(std::make_shared<State>()) {}

void InterruptListeners::Interrupt() {
  absl::MutexLock guard(&state->lock);
  state->interrupted = true;
  state->Tell();
}

void InterruptListeners::Clear() {
  absl::MutexLock guard(&state->lock);
  state->interrupted = false;
}

void InterruptListeners::SetDeadline(optional_idx ticks) {
  state->deadline.store(ticks, std::memory_order_relaxed);
}

void InterruptListeners::Listen(InterruptListener& listener) {
  absl::MutexLock guard(&state->lock);
  state->listeners.push_back(&listener);
  if (state->interrupted || state->Passed()) {
    listener.Interrupted();
  } else {
    state->Arm();
  }
}

void InterruptListeners::Unlisten(InterruptListener& listener) {
  absl::MutexLock guard(&state->lock);
  auto& listeners = state->listeners;
  *absl::c_find(listeners, &listener) = listeners.back();
  listeners.pop_back();
}

bool InterruptListeners::Sleep(absl::Duration duration) {
  absl::Mutex mutex;
  InterruptFlag interrupted(this, mutex);
  absl::MutexLock guard(&mutex);
  return !mutex.AwaitWithTimeout(
    absl::Condition(&interrupted, &InterruptFlag::Raised), duration);
}

}  // namespace duckdb
