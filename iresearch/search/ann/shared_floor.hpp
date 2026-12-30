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

#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <limits>
#include <span>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/sort/top_k.hpp"

namespace irs::ann {

class SharedFloor {
 public:
  explicit SharedFloor(uint32_t k,
                       score_t seed = std::numeric_limits<score_t>::lowest())
    : _k{k}, _best{std::max(k, 1U)}, _floor{seed} {}

  uint32_t K() const noexcept { return _k; }

  score_t Load() const noexcept {
    return _floor.load(std::memory_order_acquire);
  }

  void Reset(score_t seed) noexcept {
    absl::MutexLock lock{&_mutex};
    _best.Restart(std::max(_k, 1U));
    _floor.store(seed, std::memory_order_release);
  }

  void Merge(std::span<const score_t> lowers) {
    constexpr size_t kCheapToCut = 256;
    if (_k == 0 || lowers.empty()) {
      return;
    }
    absl::MutexLock lock{&_mutex};
    const auto floor = _floor.load(std::memory_order_relaxed);
    for (const auto lower : lowers) {
      if (lower > floor) {
        _best.Add(lower);
      }
    }
    const auto* const worst = _k <= kCheapToCut || lowers.size() >= _k
                                ? _best.Worst()
                                : _best.NearWorst();
    if (worst && *worst > floor) {
      _floor.store(*worst, std::memory_order_release);
    }
  }

 private:
  uint32_t _k;
  absl::Mutex _mutex;
  ordering::BestValues<score_t> _best ABSL_GUARDED_BY(_mutex);
  std::atomic<score_t> _floor{std::numeric_limits<score_t>::lowest()};
};

}  // namespace irs::ann
