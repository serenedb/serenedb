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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <iresearch/common/types.hpp>
#include <iresearch/parallel/interrupt.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yaclib/algo/one_shot_event.hpp>
#include <yaclib/exe/executor.hpp>

#include "server/utils/message_buffer.h"

namespace sdb::pg {

inline constexpr size_t kCopyBatchBytes = 1 << 20;
inline constexpr size_t kCopyStreamBatchesPerThread = 4;
inline constexpr size_t kCopyBatchesInFlight = 64;

struct CopyBatch {
  uint64_t seq = 0;
  uint64_t offset = 0;
  std::vector<std::string_view> segments;
  std::deque<std::string> owned;
  std::shared_ptr<void> owner;
  size_t bytes = 0;

  void AddView(std::string_view rows) {
    segments.emplace_back(rows);
    bytes += rows.size();
  }

  void AddOwned(std::string rows) {
    rows.reserve(rows.size() + message::kChunkPadding);
    AddView(owned.emplace_back(std::move(rows)));
  }

  bool Empty() const noexcept { return segments.empty(); }
};

struct CopyInTarget {
  std::string source;
  std::vector<duckdb::LogicalType> types;
  std::vector<std::string> names;
};

class CopyBatchLease;

class CopyInBatches {
 public:
  explicit CopyInBatches(size_t capacity = kCopyBatchesInFlight);

  CopyInBatches(const CopyInBatches&) = delete;
  CopyInBatches& operator=(const CopyInBatches&) = delete;

  void OnStarve(std::function<void()> callback) {
    _on_starve = std::move(callback);
  }
  void OnWake(std::function<void()> callback) {
    _on_wake = std::move(callback);
  }
  void UsePool(message::ChunkPool* pool) noexcept { _pool = pool; }
  bool Starving() const;
  bool Pending() const;
  bool NeedSpace();
  auto SpaceReady(yaclib::IExecutor& io) noexcept { return _space.AwaitOn(io); }
  void ResetSpace() noexcept { _space.Reset(); }
  void Push(std::unique_ptr<CopyBatch> batch, message::Chain released);
  void Release(message::Chain released);
  void Finish();
  void Fail(std::exception_ptr error);
  void Abort();
  bool Aborted() const;
  void Nudge();
  bool Ended() const;
  size_t Capacity() const noexcept { return _capacity; }

  CopyBatchLease Next();
  bool ParkUntilPush(const duckdb::InterruptState& state);
  void Parked() const;
  void WakeParked();
  void Done(uint64_t seq);

 private:
  using Lock = duckdb::annotated_unique_lock<duckdb::annotated_mutex>;

  struct Released {
    uint64_t seq;
    message::Chain chunks;
  };

  bool Full() const;
  std::vector<duckdb::InterruptState> TakeWaiters(uint64_t count)
    DUCKDB_REQUIRES(_waiters.lock);
  std::vector<duckdb::InterruptState> TakeAllWaiters()
    DUCKDB_REQUIRES(_waiters.lock);
  void Starve() const;
  void ThrowIfFailed(Lock& lock) DUCKDB_NO_THREAD_SAFETY_ANALYSIS;
  bool SpinForPush(Lock& lock) DUCKDB_NO_THREAD_SAFETY_ANALYSIS;
  void WaitForPush(Lock& lock) DUCKDB_NO_THREAD_SAFETY_ANALYSIS;

  duckdb::StateWithBlockableTasks _waiters;
  const uint64_t _capacity;
  std::deque<std::unique_ptr<CopyBatch>> _window;
  std::deque<uint8_t> _done;
  std::deque<Released> _released;
  uint64_t _pushed = 0;
  uint64_t _taken = 0;
  uint64_t _watermark = 0;
  uint64_t _outstanding = 0;
  uint64_t _parked = 0;
  std::exception_ptr _error;
  bool _finished = false;
  bool _aborted = false;
  bool _nudged = false;
  bool _space_waiter = false;
  yaclib::OneShotEvent _space;
  std::function<void()> _on_starve;
  std::function<void()> _on_wake;
  message::ChunkPool* _pool = nullptr;
  std::atomic<uint64_t> _changes{0};
  std::atomic<int64_t> _last_push{0};
};

class CopyBatchLease {
 public:
  CopyBatchLease() = default;
  explicit CopyBatchLease(CopyInBatches& queue, CopyBatch& batch) noexcept
    : _queue{&queue}, _batch{&batch} {}
  CopyBatchLease(CopyBatchLease&& other) noexcept
    : _queue{std::exchange(other._queue, nullptr)},
      _batch{std::exchange(other._batch, nullptr)} {}
  CopyBatchLease& operator=(CopyBatchLease&& other) noexcept {
    if (this != &other) {
      Reset();
      _queue = std::exchange(other._queue, nullptr);
      _batch = std::exchange(other._batch, nullptr);
    }
    return *this;
  }
  ~CopyBatchLease() { Reset(); }

  void Reset() noexcept {
    if (_batch) {
      std::exchange(_queue, nullptr)->Done(std::exchange(_batch, nullptr)->seq);
    }
  }

  explicit operator bool() const noexcept { return _batch != nullptr; }
  CopyBatch& operator*() const noexcept { return *_batch; }
  CopyBatch* operator->() const noexcept { return _batch; }

 private:
  CopyInBatches* _queue = nullptr;
  CopyBatch* _batch = nullptr;
};

}  // namespace sdb::pg
