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

#include "server/catalog/drain_gate.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/mutex.h>

#include <utility>

#include "iresearch/utils/debug/assert.hpp"

namespace sdb::utils {

auto DrainGate::Enter(duckdb::ClientContext& context) -> Pass {
  if (auto pass = TryEnter()) {
    return pass;
  }
  absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
  context.Await([this] { return !IsClosed(); });
  [[maybe_unused]] const auto previous =
    _state.fetch_add(kPass, std::memory_order_acquire);
  SDB_ASSERT(previous < kCloser);
  return Pass{this};
}

auto DrainGate::TryEnter() noexcept -> Pass {
  if (_state.fetch_add(kPass, std::memory_order_acquire) >= kCloser) {
    Leave();
    return {};
  }
  return Pass{this};
}

auto DrainGate::Close(duckdb::ClientContext& context) -> Closed {
  absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
  _state.fetch_add(kCloser, std::memory_order_relaxed);
  absl::Cleanup reopen = [this] {
    _state.fetch_sub(kCloser, std::memory_order_relaxed);
  };
  context.Await(
    [this] { return Passes(_state.load(std::memory_order_acquire)) == 0; });
  std::move(reopen).Cancel();
  return Closed{this};
}

void DrainGate::Leave() noexcept {
  const auto previous = _state.fetch_sub(kPass, std::memory_order_release);
  SDB_ASSERT(Passes(previous) != 0);
  if (previous >= kCloser && Passes(previous) == 1) {
    duckdb::ClientContext::Notify();
  }
}

void DrainGate::Open() noexcept {
  [[maybe_unused]] const auto previous =
    _state.fetch_sub(kCloser, std::memory_order_release);
  SDB_ASSERT(previous >= kCloser);
  duckdb::ClientContext::Notify();
}

}  // namespace sdb::utils
