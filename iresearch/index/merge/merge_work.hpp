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

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/index/merge/merge_plan.hpp"

namespace irs {

using UnitFits = absl::FunctionRef<bool(size_t unit)>;

using MergeFits = absl::FunctionRef<bool(uint64_t memory)>;

inline bool AlwaysFits(uint64_t) noexcept { return true; }

class MergeWork {
 public:
  MergeWork(std::span<const MergeUnit> units, bool ivf, size_t threads,
            bool shuffled = false);

  std::optional<size_t> Pick(UnitFits fits) const;
  void Start(size_t unit);
  void Finish(size_t unit);

  bool Done() const noexcept { return _finished == _units.size(); }
  bool Running() const noexcept { return _running != 0; }

 private:
  static constexpr size_t kNone = std::numeric_limits<size_t>::max();

  enum class State : uint8_t {
    Waiting,
    Running,
    Done,
  };

  bool Is(size_t unit, State state) const noexcept {
    return unit != kNone && _state[unit] == state;
  }
  uint64_t CostOf(size_t unit) const noexcept {
    return unit == kNone ? 0 : _units[unit].cost;
  }
  std::optional<size_t> FirstFitting(std::span<const size_t> ranked,
                                     size_t next, UnitFits fits) const;
  void SkipStarted(std::span<const size_t> ranked, size_t& next) const noexcept;
  bool PostingsOpen() const noexcept;
  uint64_t PartsTail() const noexcept;
  uint64_t AfterColumns() const noexcept;

  std::span<const MergeUnit> _units;
  std::vector<State> _state;
  std::vector<size_t> _norms;
  std::vector<size_t> _columns;
  std::vector<size_t> _copies;
  std::vector<size_t> _parts;
  std::vector<size_t> _part_of;
  std::vector<size_t> _links;
  size_t _columns_commit = kNone;
  size_t _norms_commit = kNone;
  size_t _ann = kNone;
  size_t _index = kNone;
  size_t _norm_next = 0;
  size_t _column_next = 0;
  size_t _copy_next = 0;
  size_t _copies_running = 0;
  size_t _part_next = 0;
  size_t _link_next = 0;
  size_t _norms_left = 0;
  size_t _columns_left = 0;
  size_t _running = 0;
  size_t _finished = 0;
  uint64_t _norms_rem = 0;
  uint64_t _columns_rem = 0;
  uint64_t _parts_rem = 0;
  uint64_t _links_rem = 0;
  uint64_t _threads;
  bool _ivf;
  bool _shuffled;
  bool _norm_running = false;
  bool _link_running = false;
};

class PrepWork {
 public:
  explicit PrepWork(std::span<const PrepUnit> units, bool shuffled = false);

  std::optional<size_t> Pick(UnitFits fits) const;
  void Start(size_t unit);
  void Finish(size_t unit);

  bool Done() const noexcept { return _finished == _units.size(); }
  bool Running() const noexcept { return _running != 0; }

 private:
  static constexpr size_t kNone = std::numeric_limits<size_t>::max();

  struct Group {
    std::vector<size_t> units;
    std::vector<size_t> left;
    size_t next = 0;
    uint32_t phase = 0;
    uint64_t remaining = 0;
  };

  void Advance(Group& group) noexcept;

  std::span<const PrepUnit> _units;
  std::vector<bool> _started;
  std::vector<Group> _groups;
  size_t _plan = kNone;
  bool _plan_started = false;
  size_t _running = 0;
  size_t _finished = 0;
  bool _shuffled;
};

struct StageUnit {
  MergeStage stage = MergeStage::Work;
  size_t unit = 0;
};

struct MergeParts {
  uint64_t done = 0;
  uint64_t planned = 0;
};

class MergeStages {
 public:
  MergeStages(const MergePlan& plan, size_t threads, bool shuffled = false);

  std::optional<StageUnit> Pick(MergeFits fits = AlwaysFits) const;
  void Start(StageUnit unit);
  void Finish(StageUnit unit);

  uint64_t Memory(StageUnit unit) const noexcept;

  bool Done() const noexcept { return _work && _work->Done(); }
  bool Running() const noexcept {
    return _setup_running || (_prep && _prep->Running()) ||
           (_work && _work->Running());
  }

  MergeParts Parts() const noexcept {
    // Relaxed loads of two counters: the plan of a part may read stale
    // after its finish, so clamp to keep done <= planned.
    const auto done = _parts_done.load(std::memory_order_relaxed);
    return {
      .done = done,
      .planned =
        std::max(_parts_planned.load(std::memory_order_relaxed), done),
    };
  }

 private:
  void Plan(size_t parts) noexcept {
    _parts_planned.fetch_add(parts, std::memory_order_relaxed);
  }

  const MergePlan& _plan;
  size_t _threads;
  bool _shuffled;
  bool _setup = false;
  bool _setup_running = false;
  std::optional<PrepWork> _prep;
  std::optional<MergeWork> _work;
  std::atomic<uint64_t> _parts_done{0};
  std::atomic<uint64_t> _parts_planned{0};
};

}  // namespace irs
