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

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>

#include "iresearch/utils/debug/assert.hpp"

namespace irs {

using MergeProgress = std::function<bool()>;

struct PartCounts {
  uint64_t done = 0;
  uint64_t planned = 0;
};

class PartCounter {
 public:
  void Plan(size_t parts) noexcept {
    _planned.fetch_add(parts, std::memory_order_relaxed);
  }

  void Finish() noexcept { _done.fetch_add(1, std::memory_order_relaxed); }

  PartCounts Counts() const noexcept {
    // Relaxed loads of two counters: the plan of a part may read stale
    // after its finish, so clamp to keep done <= planned.
    const auto done = _done.load(std::memory_order_relaxed);
    return {
      .done = done,
      .planned = std::max(_planned.load(std::memory_order_relaxed), done),
    };
  }

 private:
  std::atomic<uint64_t> _done{0};
  std::atomic<uint64_t> _planned{0};
};

class ProgressTracker {
 public:
  explicit ProgressTracker(const MergeProgress& progress, size_t count) noexcept
    : _progress(&progress), _count(count) {
    SDB_ASSERT(progress);
  }

  bool operator()(size_t hits = 1) {
    _hits += hits;
    if (_hits > _count) {
      _hits = 0;
      _valid = (*_progress)();
    }
    return _valid;
  }

  explicit operator bool() const noexcept { return _valid; }

 private:
  const MergeProgress* _progress;
  const size_t _count;
  size_t _hits{0};
  bool _valid{true};
};

}  // namespace irs
