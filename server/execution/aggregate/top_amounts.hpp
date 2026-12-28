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

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/utils/sort/select.hpp"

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

template<typename Word>
void AddLoad(Word& load, uint64_t amount) {
  load = static_cast<Word>(
    std::min<uint64_t>(load + amount, std::numeric_limits<Word>::max()));
}

template<typename Word>
Word NthLargest(std::span<const Word> loads, size_t nth,
                std::vector<Word>& scratch) {
  scratch.assign(loads.begin(), loads.end());
  ordering::Select(scratch.data(), scratch.size(), nth, std::greater{});
  return scratch[nth];
}

struct LoadRange {
  uint64_t low;
  uint64_t high;
  bool drops_lower;
};

template<typename Word>
class HeaviestFirst {
 public:
  bool Start(std::span<const Word> loads, size_t bins, uint64_t least,
             uint64_t slack = 0) {
    _heavy.clear();
    absl::c_copy_if(loads, std::back_inserter(_heavy),
                    [&](Word load) { return load > least; });
    if (_heavy.size() < bins) {
      return false;
    }
    ordering::Select(_heavy.data(), _heavy.size(), bins - 1, std::greater{});
    _heaviest = _heavy[bins - 1] - slack;
    _round = Round::Heaviest;
    return true;
  }
  void TakeRest() { _round = Round::Rest; }
  void TakeAll() { _round = Round::All; }

  bool TakesAll() const { return _round == Round::All; }
  LoadRange Taken(uint64_t least) const {
    static constexpr uint64_t kUnbounded = std::numeric_limits<uint64_t>::max();
    return _round == Round::Heaviest
             ? LoadRange{_heaviest, kUnbounded, false}
             : LoadRange{least, TakesAll() ? kUnbounded : _heaviest, true};
  }

 private:
  enum class Round : uint8_t {
    All,
    Heaviest,
    Rest,
  };

  Round _round = Round::All;
  uint64_t _heaviest = 0;
  std::vector<Word> _heavy;
};

}  // namespace irs
