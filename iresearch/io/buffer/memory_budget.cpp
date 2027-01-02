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

#include "iresearch/io/buffer/memory_budget.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>

#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {
namespace {

bool Counts(char way) noexcept {
  static const char* const ways = std::getenv("SIX_COUNT");
  return ways && std::strchr(ways, way);
}

int64_t BatchWithin(idx_t limit) noexcept {
  static const bool is_big = Counts('b') || Counts('c');
  constexpr int64_t kMost = int64_t{1} << 20;
  return is_big ? std::clamp<int64_t>(
                    static_cast<int64_t>(
                      std::min(limit, idx_t{1} << 40) /
                      (SharedCounter::kSlots * SharedCounter::kSlots)),
                    SharedCounter::kBatch, kMost)
                : SharedCounter::kBatch;
}

void AddWithin(SharedCounter& counter, int64_t delta, idx_t slot,
               int64_t batch) noexcept {
  if (delta > -batch && delta < batch) {
    auto& cached = counter.slots[slot].delta;
    const auto next =
      cached.fetch_add(delta, std::memory_order_relaxed) + delta;
    if (next > -batch && next < batch) {
      return;
    }
    delta = cached.exchange(0, std::memory_order_relaxed);
  }
  counter.total.fetch_add(delta, std::memory_order_relaxed);
}

}  // namespace

idx_t SharedCounter::SlotIndex() noexcept {
  return TaskScheduler::GetEstimatedCPUId() % kSlots;
}

void SharedCounter::Add(int64_t delta, idx_t slot) noexcept {
  static const auto batch =
    Counts('b') ? BatchWithin(idx_t{1} << 40) : kBatch;
  AddWithin(*this, delta, slot, batch);
}

idx_t SharedCounter::Get(bool flush) const noexcept {
  int64_t used;
  if (flush) {
    int64_t delta = 0;
    for (auto& slot : slots) {
      delta += slot.delta.exchange(0, std::memory_order_relaxed);
    }
    used = total.fetch_add(delta, std::memory_order_relaxed) + delta;
  } else {
    used = total.load(std::memory_order_relaxed);
  }
  return used > 0 ? static_cast<idx_t>(used) : 0;
}

idx_t SharedBudget::TrySetLimit(idx_t bytes) noexcept {
  auto used = Used();
  if (used <= bytes) {
    const auto previous = _limit.exchange(bytes);
    used = Used();
    if (used <= bytes) {
      return 0;
    }
    _limit.store(previous);
  }
  return used - bytes;
}

std::string SharedBudget::Usage() const {
  return absl::StrCat(StringUtil::BytesToHumanReadableString(Used()), "/",
                      StringUtil::BytesToHumanReadableString(Limit()), " used",
                      _parent ? " by this session" : "");
}

idx_t SharedBudget::Take(idx_t bytes, idx_t slot) noexcept {
  const auto batch = BatchWithin(Limit());
  if (bytes && bytes < static_cast<idx_t>(batch)) {
    SDB_PARK_ONCE_ON_FAILURE("budget_before_small_charge");
    const auto delta = static_cast<int64_t>(bytes);
    AddWithin(_reserved, delta, slot, batch);
    const auto maximum = Limit();
    if (maximum >= static_cast<idx_t>(batch) && Estimate() < maximum) {
      return 0;
    }
    AddWithin(_reserved, -delta, slot, batch);
  }
  static const bool adds = Counts('f');
  if (adds) {
    const auto used = Estimate();
    const auto maximum = Limit();
    if (used < maximum && (maximum - used) / 1024 > bytes) {
      _reserved.total.fetch_add(static_cast<int64_t>(bytes),
                                std::memory_order_relaxed);
      return 0;
    }
  }

  auto current = _reserved.total.load(std::memory_order_relaxed);
  bool flushed = false;
  while (true) {
    const auto maximum =
      std::min<idx_t>(Limit(), std::numeric_limits<int64_t>::max());
    const auto used = current > 0 ? static_cast<idx_t>(current) : 0;
    if (used > maximum || bytes > maximum - used) {
      if (!flushed) {
        Used();
        current = _reserved.total.load(std::memory_order_relaxed);
        flushed = true;
        continue;
      }
      if (used > maximum) {
        const auto excess = used - maximum;
        return excess + std::min(bytes, kUnlimited - excess);
      }
      return bytes - (maximum - used);
    }
    const auto delta = static_cast<int64_t>(bytes);
    if (_reserved.total.compare_exchange_weak(current, current + delta)) {
      const auto latest = Limit();
      if (used + bytes <= latest) {
        return 0;
      }
      _reserved.total.fetch_sub(delta, std::memory_order_relaxed);
      return used + bytes - latest;
    }
  }
}

SharedBudget::Failure SharedBudget::TryCharge(idx_t bytes,
                                              idx_t slot) noexcept {
  for (auto* budget = this; budget; budget = budget->_parent) {
    if (const auto missing = budget->Take(bytes, slot)) [[unlikely]] {
      Release(bytes, slot, budget);
      return {budget, missing};
    }
  }
  return {};
}

void SharedBudget::Overdraw(idx_t bytes) noexcept {
  const auto slot = SharedCounter::SlotIndex();
  for (auto* budget = this; budget; budget = budget->_parent) {
    AddWithin(budget->_reserved, static_cast<int64_t>(bytes), slot,
              BatchWithin(budget->Limit()));
  }
}

void SharedBudget::Release(idx_t bytes, idx_t slot,
                           const SharedBudget* stop) noexcept {
  for (auto* budget = this; budget != stop; budget = budget->_parent) {
    AddWithin(budget->_reserved, -static_cast<int64_t>(bytes), slot,
              BatchWithin(budget->Limit()));
  }
}

LocalBudget::~LocalBudget() {
  SDB_ASSERT(_used == 0);
  Release();
}

LocalBudget& LocalBudget::operator=(LocalBudget&& other) noexcept {
  if (this != &other) {
    SDB_ASSERT(_used == 0);
    Release();
    _parent = other._parent;
    _held = std::exchange(other._held, 0);
    _used = std::exchange(other._used, 0);
    _tag = other._tag;
  }
  return *this;
}

void LocalBudget::Grow(idx_t shortfall) {
  auto& pool = BufferPool::Get();
  const auto step = std::min(_held, kMaxStep);
  if (step <= shortfall || pool.TryCharge(*_parent, _tag, step)) {
    pool.Charge(*_parent, _tag, shortfall);
    _held += shortfall;
    return;
  }
  _held += step;
}

void LocalBudget::Trim() noexcept {
  if (const auto spare = Available()) {
    BufferPool::Get().Free(*_parent, _tag, spare);
    _held = _used;
  }
}

void LocalBudget::Release() noexcept {
  if (_held) {
    BufferPool::Get().Free(*_parent, _tag, std::exchange(_held, 0));
  }
}

}  // namespace duckdb
