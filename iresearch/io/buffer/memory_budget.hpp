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

#include <absl/base/optimization.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <limits>
#include <string>
#include <utility>

#include "iresearch/io/buffer/memory_tag.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

struct SharedCounter {
  static constexpr idx_t kSlots = 64;
  static constexpr int64_t kBatch = 32 * 1024;

  static idx_t SlotIndex() noexcept;
  void Add(int64_t delta, idx_t slot) noexcept;
  idx_t Get(bool flush) const noexcept;

  struct ABSL_CACHELINE_ALIGNED Slot {
    std::atomic<int64_t> delta{0};
  };
  mutable std::atomic<int64_t> total{0};
  mutable std::array<Slot, kSlots> slots;
};

class SharedBudget {
 public:
  static constexpr idx_t kUnlimited = std::numeric_limits<idx_t>::max();

  struct Failure {
    const SharedBudget* full;
    idx_t missing;

    explicit operator bool() const noexcept { return full != nullptr; }
  };

  explicit constexpr SharedBudget(idx_t limit = kUnlimited) noexcept
    : _limit(limit) {}
  SharedBudget(SharedBudget& parent, idx_t limit) noexcept
    : _parent(&parent), _limit(limit) {}

  [[nodiscard]] Failure TryCharge(
    idx_t bytes, idx_t slot = SharedCounter::SlotIndex()) noexcept {
    return TryCharge(bytes, slot, nullptr);
  }
  void Overdraw(idx_t bytes) noexcept;
  void Free(idx_t bytes, idx_t slot = SharedCounter::SlotIndex()) noexcept {
    Release(bytes, slot, nullptr);
  }

  idx_t Used() const noexcept { return _reserved.Get(true); }
  idx_t Estimate() const noexcept { return _reserved.Get(false); }
  idx_t Limit() const noexcept { return _limit.load(); }
  [[nodiscard]] idx_t TrySetLimit(idx_t bytes) noexcept;
  void SetLimit(idx_t bytes) noexcept { _limit.store(bytes); }
  std::string Usage() const;

 private:
  friend class BufferPool;
  [[nodiscard]] Failure TryCharge(
    idx_t bytes, idx_t slot, const std::atomic<idx_t>* reclaiming) noexcept;
  idx_t Take(idx_t bytes, idx_t slot,
             const std::atomic<idx_t>* reclaiming) noexcept;
  void Release(idx_t bytes, idx_t slot, const SharedBudget* stop) noexcept;

  SharedBudget* _parent = nullptr;
  std::atomic<idx_t> _limit;
  SharedCounter _reserved;
};

class LocalBudget {
 public:
  LocalBudget(SharedBudget& parent, MemoryTag tag) noexcept
    : _parent(&parent), _tag(tag) {}
  ~LocalBudget();
  LocalBudget(LocalBudget&& other) noexcept
    : _parent(other._parent),
      _held(std::exchange(other._held, 0)),
      _used(std::exchange(other._used, 0)),
      _tag(other._tag) {}
  LocalBudget& operator=(LocalBudget&& other) noexcept;

  void Charge(idx_t bytes) {
    if (bytes > Available()) [[unlikely]] {
      Grow(bytes - Available());
    }
    _used += bytes;
  }
  void Free(idx_t bytes) noexcept {
    SDB_ASSERT(bytes <= _used);
    _used -= bytes;
    if (Available() > kMaxSpare) [[unlikely]] {
      Trim();
    }
  }
  void Trim() noexcept;

 private:
  static constexpr idx_t kMaxStep = idx_t(1) << 20;
  static constexpr idx_t kMaxSpare = 2 * kMaxStep;

  idx_t Available() const noexcept { return _held - _used; }
  void Grow(idx_t shortfall);
  void Release() noexcept;

  SharedBudget* _parent;
  idx_t _held = 0;
  idx_t _used = 0;
  MemoryTag _tag;
};

}  // namespace duckdb
