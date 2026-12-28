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

#include <algorithm>
#include <atomic>
#include <cstdint>

namespace irs {

class TopFloor {
 public:
  explicit TopFloor(int64_t start) { Restart(start); }

  int64_t Proven() const { return _proven.load(std::memory_order_relaxed); }
  int64_t LeastKept() const {
    return std::max(Proven(), _least_kept.load(std::memory_order_relaxed));
  }

  void Raise(int64_t proven, bool holds_enough_ties) {
    RaiseTo(_proven, proven);
    if (holds_enough_ties) {
      RaiseTo(_least_kept, proven + 1);
    }
  }
  void Restart(int64_t start) {
    _proven.store(start, std::memory_order_relaxed);
    _least_kept.store(start, std::memory_order_relaxed);
  }

 private:
  static void RaiseTo(std::atomic<int64_t>& amount, int64_t raised) {
    if (amount.load(std::memory_order_relaxed) < raised) {
      amount.fetch_max(raised, std::memory_order_relaxed);
    }
  }

  ABSL_CACHELINE_ALIGNED std::atomic<int64_t> _proven;
  std::atomic<int64_t> _least_kept;
};

}  // namespace irs
