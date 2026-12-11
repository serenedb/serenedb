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

#include "pg/copy_in_batches.h"

#include <algorithm>
#include <chrono>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/assert.hpp>

namespace sdb::pg {

using Guard = duckdb::annotated_lock_guard<duckdb::annotated_mutex>;

namespace {

constexpr uint64_t kWindowFactor = 4;
constexpr int64_t kSpinWhilePushedWithin = 1'000'000;
constexpr int64_t kSpinFor = 250'000;
constexpr int kRelaxesPerCheck = 32;

void Wake(const std::vector<duckdb::InterruptState>& waiters) {
  for (const auto& waiter : waiters) {
    waiter.Callback();
  }
}

int64_t SteadyNanos() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
           std::chrono::steady_clock::now().time_since_epoch())
    .count();
}

void Relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
  __builtin_ia32_pause();
#elif defined(__aarch64__)
  asm volatile("yield");
#endif
}

}  // namespace

CopyInBatches::CopyInBatches(size_t capacity)
  : _capacity{std::max<size_t>(capacity, 2)} {}

bool CopyInBatches::Full() const {
  return _outstanding >= _capacity ||
         _pushed - _watermark >= _capacity * kWindowFactor;
}

bool CopyInBatches::Starving() const {
  Guard guard{_waiters.lock};
  return _parked != 0 && _taken == _pushed && !_finished && !_aborted;
}

bool CopyInBatches::Pending() const {
  Guard guard{_waiters.lock};
  return _taken != _pushed || _finished || _aborted || _error;
}

bool CopyInBatches::NeedSpace() {
  std::vector<duckdb::InterruptState> waiters;
  {
    Guard guard{_waiters.lock};
    if (_aborted || !Full()) {
      return false;
    }
    _space_waiter = true;
    waiters = TakeWaiters(_pushed - _taken);
  }
  Wake(waiters);
  return true;
}

void CopyInBatches::Push(std::unique_ptr<CopyBatch> batch,
                         message::Chain released) {
  std::vector<duckdb::InterruptState> waiters;
  {
    Guard guard{_waiters.lock};
    if (_aborted) {
      return;
    }
    batch->seq = _pushed;
    _window.emplace_back(std::move(batch));
    _done.emplace_back(0);
    if (released.head) {
      _released.emplace_back(_pushed, std::move(released));
    }
    ++_pushed;
    ++_outstanding;
    _last_push.store(SteadyNanos(), std::memory_order_relaxed);
    _changes.fetch_add(1, std::memory_order_release);
    waiters = TakeWaiters(1);
  }
  Wake(waiters);
}

bool CopyInBatches::ParkUntilPush(const duckdb::InterruptState& state) {
  Guard guard{_waiters.lock};
  if (_taken != _pushed || _finished || _aborted || _nudged || _error) {
    return false;
  }
  _waiters.BlockTask(state);
  ++_parked;
  return true;
}

void CopyInBatches::Parked() const {
  Starve();
  SDB_PARK_ONCE_ON_FAILURE("pause_copy_take_blocked");
}

void CopyInBatches::WakeParked() {
  std::vector<duckdb::InterruptState> waiters;
  {
    Guard guard{_waiters.lock};
    waiters = TakeAllWaiters();
  }
  Wake(waiters);
}

void CopyInBatches::Release(message::Chain released) {
  if (!released.head) {
    return;
  }
  {
    Guard guard{_waiters.lock};
    if (_pushed != _watermark) {
      _released.emplace_back(_pushed - 1, std::move(released));
      return;
    }
  }
  if (_pool) {
    _pool->Give(std::move(released));
  }
}

void CopyInBatches::Finish() {
  std::vector<duckdb::InterruptState> waiters;
  {
    Guard guard{_waiters.lock};
    _finished = true;
    waiters = TakeAllWaiters();
  }
  Wake(waiters);
}

void CopyInBatches::Fail(std::exception_ptr error) {
  std::vector<duckdb::InterruptState> waiters;
  {
    Guard guard{_waiters.lock};
    if (!_error) {
      _error = std::move(error);
    }
    waiters = TakeAllWaiters();
  }
  Wake(waiters);
}

void CopyInBatches::Abort() {
  std::vector<duckdb::InterruptState> waiters;
  bool space = false;
  {
    Guard guard{_waiters.lock};
    _aborted = true;
    while (_pushed != _taken) {
      _window.pop_back();
      _done.pop_back();
      --_pushed;
      --_outstanding;
    }
    if (_pushed == _watermark) {
      _released.clear();
    } else {
      for (auto& released : _released) {
        released.seq = std::min(released.seq, _pushed - 1);
      }
    }
    space = std::exchange(_space_waiter, false);
    waiters = TakeAllWaiters();
  }
  Wake(waiters);
  if (space) {
    _space.Set();
    if (_on_wake) {
      _on_wake();
    }
  }
}

bool CopyInBatches::Aborted() const {
  Guard guard{_waiters.lock};
  return _aborted;
}

void CopyInBatches::Nudge() {
  std::vector<duckdb::InterruptState> waiters;
  {
    Guard guard{_waiters.lock};
    _nudged = true;
    waiters = TakeAllWaiters();
  }
  Wake(waiters);
}

bool CopyInBatches::Ended() const {
  Guard guard{_waiters.lock};
  return _finished || _aborted;
}

CopyBatchLease CopyInBatches::Next() {
  Lock lock{_waiters.lock};
  bool spin = true;
  for (;;) {
    if (_taken != _pushed) {
      return CopyBatchLease{*this, *_window[_taken++ - _watermark]};
    }
    ThrowIfFailed(lock);
    if (_finished || _aborted || std::exchange(_nudged, false)) {
      return {};
    }
    if (spin) {
      spin = SpinForPush(lock);
      continue;
    }
    WaitForPush(lock);
    spin = true;
  }
}

bool CopyInBatches::SpinForPush(Lock& lock) {
  const auto now = SteadyNanos();
  const auto last = _last_push.load(std::memory_order_relaxed);
  if (now - last > kSpinWhilePushedWithin) {
    return false;
  }
  const auto deadline = std::min(last + kSpinWhilePushedWithin, now + kSpinFor);
  const auto seen = _changes.load(std::memory_order_acquire);
  lock.unlock();
  bool changed = false;
  do {
    for (int i = 0; i < kRelaxesPerCheck; ++i) {
      Relax();
    }
    changed = _changes.load(std::memory_order_acquire) != seen;
  } while (!changed && SteadyNanos() < deadline);
  SDB_PARK_ONCE_ON_FAILURE("pause_copy_take_spun");
  lock.lock();
  return changed;
}

void CopyInBatches::Done(uint64_t seq) {
  std::vector<std::unique_ptr<CopyBatch>> finished;
  std::vector<message::Chain> chunks;
  bool space = false;
  {
    Guard guard{_waiters.lock};
    _done[seq - _watermark] = 1;
    --_outstanding;
    while (!_done.empty() && _done.front() != 0) {
      _done.pop_front();
      finished.emplace_back(std::move(_window.front()));
      _window.pop_front();
      ++_watermark;
    }
    while (!_released.empty() && _released.front().seq < _watermark) {
      chunks.emplace_back(std::move(_released.front().chunks));
      _released.pop_front();
    }
    if (!Full()) {
      space = std::exchange(_space_waiter, false);
    }
  }
  if (_pool) {
    for (auto& chain : chunks) {
      _pool->Give(std::move(chain));
    }
  }
  if (space) {
    _space.Set();
    if (_on_wake) {
      _on_wake();
    }
  }
}

std::vector<duckdb::InterruptState> CopyInBatches::TakeWaiters(uint64_t count) {
  if (_parked == 0 || count == 0) {
    return {};
  }
  auto waiters = _waiters.TakeBlockedTasks(count);
  _parked -= waiters.size();
  return waiters;
}

std::vector<duckdb::InterruptState> CopyInBatches::TakeAllWaiters() {
  _parked = 0;
  _changes.fetch_add(1, std::memory_order_release);
  return _waiters.TakeBlockedTasks();
}

void CopyInBatches::Starve() const {
  if (_on_starve) {
    _on_starve();
  }
  if (_on_wake) {
    _on_wake();
  }
}

void CopyInBatches::ThrowIfFailed(Lock& lock) {
  if (_error) {
    auto error = _error;
    lock.unlock();
    std::rethrow_exception(error);
  }
}

void CopyInBatches::WaitForPush(Lock& lock) {
  auto signal = duckdb::make_shared_ptr<duckdb::InterruptDoneSignalState>();
  _waiters.BlockTask(duckdb::InterruptState{
    duckdb::weak_ptr<duckdb::InterruptDoneSignalState>{signal}});
  ++_parked;
  lock.unlock();
  Starve();
  SDB_PARK_ONCE_ON_FAILURE("pause_copy_take_blocked");
  {
    duckdb::TaskScheduler::BlockingScope blocking;
    signal->Await();
  }
  lock.lock();
}

}  // namespace sdb::pg
