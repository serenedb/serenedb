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

#include "iresearch/index/merge/work.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/hash/hash.h>
#include <absl/random/random.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include "iresearch/utils/debug/fault_points.hpp"

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs {
namespace {

bool Shuffled() {
  SDB_IF_FAILURE("irs::ExecuteMerge::Shuffle") { return true; }
  return false;
}

}  // namespace

MergeWork::MergeWork(std::span<const MergeUnit> units, bool ivf, size_t threads,
                     bool shuffled)
  : _units{units},
    _state(units.size(), State::Waiting),
    _threads{std::max<uint64_t>(threads, 1)},
    _ivf{ivf},
    _shuffled{shuffled} {
  for (size_t unit = 0; unit != units.size(); ++unit) {
    const auto& work = units[unit];
    switch (work.kind) {
      case MergeUnitKind::Norms:
        _norms.push_back(unit);
        _norms_rem += work.cost;
        break;
      case MergeUnitKind::ColumnCopy:
        _copies.push_back(unit);
        [[fallthrough]];
      case MergeUnitKind::Column:
        _columns.push_back(unit);
        _columns_rem += work.cost;
        break;
      case MergeUnitKind::ColumnsCommit:
        _columns_commit = unit;
        break;
      case MergeUnitKind::NormsCommit:
        _norms_commit = unit;
        break;
      case MergeUnitKind::Ann:
        _ann = unit;
        break;
      case MergeUnitKind::TermPart:
        _parts.push_back(unit);
        _parts_rem += work.cost;
        SDB_ASSERT(work.part == _part_of.size());
        _part_of.push_back(unit);
        break;
      case MergeUnitKind::Postings:
        _links.push_back(unit);
        _links_rem += work.cost;
        break;
      case MergeUnitKind::Index:
        _index = unit;
        break;
    }
  }
  SDB_ASSERT(_columns_commit != kNone && _norms_commit != kNone &&
             _index != kNone);
  SDB_ASSERT(!_links.empty());
  SDB_ASSERT(_part_of.empty() || _part_of.size() == _links.size());
  _norms_left = _norms.size();
  _columns_left = _columns.size();
  const auto larger = [&](size_t lhs, size_t rhs) {
    const auto& l = _units[lhs];
    const auto& r = _units[rhs];
    if (l.cost != r.cost) {
      return l.cost > r.cost;
    }
    if (l.part != r.part) {
      return l.part < r.part;
    }
    return lhs < rhs;
  };
  absl::c_sort(_columns, larger);
  absl::c_sort(_copies, larger);
  absl::c_sort(_parts, larger);
  absl::c_sort(_links, [&](size_t lhs, size_t rhs) {
    return _units[lhs].part < _units[rhs].part;
  });
  if (_shuffled) {
    absl::BitGen random;
    std::shuffle(_columns.begin(), _columns.end(), random);
    std::shuffle(_parts.begin(), _parts.end(), random);
  }
}

bool MergeWork::PostingsOpen() const noexcept {
  return Is(_norms_commit, State::Done) &&
         (!_ivf || _ann == kNone || Is(_ann, State::Done));
}

uint64_t MergeWork::PartsTail() const noexcept {
  return _parts_rem / _threads + _links_rem + CostOf(_index);
}

uint64_t MergeWork::AfterColumns() const noexcept {
  return CostOf(_columns_commit) + CostOf(_ann) +
         (_ivf ? PartsTail() : CostOf(_index));
}

std::optional<size_t> MergeWork::FirstFitting(std::span<const size_t> ranked,
                                              size_t next,
                                              UnitFits fits) const {
  for (; next != ranked.size(); ++next) {
    const auto unit = ranked[next];
    if (Is(unit, State::Waiting) && fits(unit)) {
      return unit;
    }
  }
  return std::nullopt;
}

void MergeWork::SkipStarted(std::span<const size_t> ranked,
                            size_t& next) const noexcept {
  while (next != ranked.size() && !Is(ranked[next], State::Waiting)) {
    ++next;
  }
}

std::optional<size_t> MergeWork::Pick(UnitFits fits) const {
  std::optional<size_t> best;
  uint64_t best_priority = 0;
  const auto consider = [&](size_t unit, uint64_t priority) {
    if (!fits(unit)) {
      return;
    }
    if (_shuffled) {
      priority = absl::HashOf(unit, this);
    }
    if (!best || priority > best_priority ||
        (priority == best_priority && unit < *best)) {
      best = unit;
      best_priority = priority;
    }
  };
  if (!_norm_running && _norm_next != _norms.size()) {
    consider(_norms[_norm_next],
             _norms_rem + CostOf(_norms_commit) + PartsTail());
  }
  if (_copies_running == 0) {
    if (const auto copy = FirstFitting(_copies, _copy_next, fits)) {
      consider(*copy, std::numeric_limits<uint64_t>::max());
    }
  }
  if (const auto column = FirstFitting(_columns, _column_next, fits)) {
    consider(*column, std::max(CostOf(*column), _columns_rem / _threads) +
                        AfterColumns());
  }
  if (Is(_columns_commit, State::Waiting) && _columns_left == 0) {
    consider(_columns_commit, AfterColumns());
  }
  if (Is(_norms_commit, State::Waiting) && _norms_left == 0) {
    consider(_norms_commit, CostOf(_norms_commit) + PartsTail());
  }
  if (Is(_ann, State::Waiting) && Is(_columns_commit, State::Done)) {
    consider(_ann, CostOf(_ann) + (_ivf ? PartsTail() : CostOf(_index)));
  }
  if (PostingsOpen()) {
    if (const auto part = FirstFitting(_parts, _part_next, fits)) {
      consider(*part, std::max(CostOf(*part), _parts_rem / _threads) +
                        _links_rem + CostOf(_index));
    }
    if (!_link_running && _link_next != _links.size() &&
        (_part_of.empty() || Is(_part_of[_link_next], State::Done))) {
      consider(_links[_link_next], _links_rem + CostOf(_index));
    }
  }
  if (Is(_index, State::Waiting) && _finished + 1 == _units.size()) {
    consider(_index, CostOf(_index));
  }
  return best;
}

void MergeWork::Start(size_t unit) {
  SDB_ASSERT(Is(unit, State::Waiting));
  _state[unit] = State::Running;
  ++_running;
  switch (_units[unit].kind) {
    case MergeUnitKind::Norms:
      SDB_ASSERT(_norms[_norm_next] == unit);
      ++_norm_next;
      _norm_running = true;
      break;
    case MergeUnitKind::ColumnCopy:
      SkipStarted(_copies, _copy_next);
      ++_copies_running;
      [[fallthrough]];
    case MergeUnitKind::Column:
      SkipStarted(_columns, _column_next);
      break;
    case MergeUnitKind::TermPart:
      SkipStarted(_parts, _part_next);
      break;
    case MergeUnitKind::Postings:
      SDB_ASSERT(_links[_link_next] == unit);
      ++_link_next;
      _link_running = true;
      break;
    case MergeUnitKind::ColumnsCommit:
    case MergeUnitKind::NormsCommit:
    case MergeUnitKind::Ann:
    case MergeUnitKind::Index:
      break;
  }
}

void MergeWork::Finish(size_t unit) {
  SDB_ASSERT(Is(unit, State::Running));
  _state[unit] = State::Done;
  --_running;
  ++_finished;
  const auto& work = _units[unit];
  switch (work.kind) {
    case MergeUnitKind::Norms:
      _norm_running = false;
      --_norms_left;
      _norms_rem -= work.cost;
      break;
    case MergeUnitKind::ColumnCopy:
      --_copies_running;
      [[fallthrough]];
    case MergeUnitKind::Column:
      --_columns_left;
      _columns_rem -= work.cost;
      break;
    case MergeUnitKind::TermPart:
      _parts_rem -= work.cost;
      break;
    case MergeUnitKind::Postings:
      _link_running = false;
      _links_rem -= work.cost;
      break;
    case MergeUnitKind::ColumnsCommit:
    case MergeUnitKind::NormsCommit:
    case MergeUnitKind::Ann:
    case MergeUnitKind::Index:
      break;
  }
}

PrepWork::PrepWork(std::span<const PrepUnit> units, bool shuffled)
  : _units{units}, _started(units.size(), false), _shuffled{shuffled} {
  for (size_t unit = 0; unit != units.size(); ++unit) {
    const auto& work = units[unit];
    if (work.group == kPlanGroup) {
      SDB_ASSERT(_plan == kNone);
      _plan = unit;
      continue;
    }
    if (_groups.size() <= work.group) {
      _groups.resize(work.group + 1);
    }
    auto& group = _groups[work.group];
    group.units.push_back(unit);
    if (group.left.size() <= work.phase) {
      group.left.resize(work.phase + 1, 0);
    }
    ++group.left[work.phase];
    group.remaining += work.cost;
  }
  absl::BitGen random;
  for (auto& group : _groups) {
    absl::c_sort(group.units, [&](size_t lhs, size_t rhs) {
      const auto& l = _units[lhs];
      const auto& r = _units[rhs];
      if (l.phase != r.phase) {
        return l.phase < r.phase;
      }
      if (l.cost != r.cost) {
        return l.cost > r.cost;
      }
      return lhs < rhs;
    });
    if (_shuffled) {
      for (auto begin = group.units.begin(); begin != group.units.end();) {
        const auto phase = _units[*begin].phase;
        const auto end = std::find_if(begin, group.units.end(), [&](size_t u) {
          return _units[u].phase != phase;
        });
        std::shuffle(begin, end, random);
        begin = end;
      }
    }
    Advance(group);
  }
}

void PrepWork::Advance(Group& group) noexcept {
  while (group.phase < group.left.size() && group.left[group.phase] == 0) {
    ++group.phase;
  }
}

std::optional<size_t> PrepWork::Pick(UnitFits fits) const {
  std::optional<size_t> best;
  uint64_t best_priority = 0;
  for (const auto& group : _groups) {
    for (auto next = group.next; next != group.units.size(); ++next) {
      const auto unit = group.units[next];
      if (_units[unit].phase != group.phase) {
        break;
      }
      if (_started[unit] || !fits(unit)) {
        continue;
      }
      const uint64_t priority =
        _shuffled ? absl::HashOf(unit, this) : group.remaining;
      if (!best || priority > best_priority ||
          (priority == best_priority && unit < *best)) {
        best = unit;
        best_priority = priority;
      }
      break;
    }
  }
  if (!best && _plan != kNone && !_plan_started &&
      _finished + 1 == _units.size() && fits(_plan)) {
    return _plan;
  }
  return best;
}

void PrepWork::Start(size_t unit) {
  ++_running;
  if (unit == _plan) {
    SDB_ASSERT(!_plan_started);
    _plan_started = true;
    return;
  }
  SDB_ASSERT(!_started[unit]);
  _started[unit] = true;
  auto& group = _groups[_units[unit].group];
  SDB_ASSERT(_units[unit].phase == group.phase);
  while (group.next != group.units.size() &&
         _started[group.units[group.next]]) {
    ++group.next;
  }
}

void PrepWork::Finish(size_t unit) {
  SDB_ASSERT(_running != 0);
  --_running;
  ++_finished;
  if (unit == _plan) {
    return;
  }
  const auto& work = _units[unit];
  auto& group = _groups[work.group];
  group.remaining -= work.cost;
  SDB_ASSERT(group.left[work.phase] != 0);
  --group.left[work.phase];
  Advance(group);
}

std::unique_ptr<MergeUnitItem> StartStageUnit(MergePlan& plan, StageUnit unit,
                                              size_t threads) {
  switch (unit.stage) {
    case MergeStage::Setup:
      return plan.StartSetupUnit(threads);
    case MergeStage::Prep:
      return plan.StartPrepUnit(unit.unit);
    case MergeStage::Work:
      return plan.StartUnit(unit.unit);
  }
  SDB_UNREACHABLE();
}

MergeStages::MergeStages(const MergePlan& plan, size_t threads, bool shuffled)
  : _plan{plan}, _threads{threads}, _shuffled{shuffled || Shuffled()} {
  SDB_IF_FAILURE("irs::ExecuteMerge") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  switch (plan.Stage()) {
    case MergeStage::Setup:
      _setup = true;
      return;
    case MergeStage::Prep:
      _prep.emplace(plan.PrepUnits(), _shuffled);
      return;
    case MergeStage::Work:
      _work.emplace(plan.Units(), plan.Ivf(), threads, _shuffled);
      return;
  }
}

std::optional<StageUnit> MergeStages::Pick(MergeFits fits) const {
  if (_work) {
    if (const auto unit = _work->Pick(
          [&](size_t unit) { return fits(_plan.UnitMemory(unit)); })) {
      return StageUnit{.unit = *unit};
    }
    return std::nullopt;
  }
  if (_prep) {
    if (const auto unit = _prep->Pick(
          [&](size_t unit) { return fits(_plan.PrepMemory(unit)); })) {
      return StageUnit{.stage = MergeStage::Prep, .unit = *unit};
    }
    return std::nullopt;
  }
  if (_setup && !_setup_running) {
    return StageUnit{.stage = MergeStage::Setup};
  }
  return std::nullopt;
}

void MergeStages::Start(StageUnit unit) {
  switch (unit.stage) {
    case MergeStage::Setup:
      SDB_ASSERT(_setup && !_setup_running);
      _setup_running = true;
      return;
    case MergeStage::Prep:
      _prep->Start(unit.unit);
      return;
    case MergeStage::Work:
      _work->Start(unit.unit);
      return;
  }
}

void MergeStages::Finish(StageUnit unit) {
  switch (unit.stage) {
    case MergeStage::Setup:
      _setup = false;
      _setup_running = false;
      if (_plan.Stage() == MergeStage::Prep) {
        _prep.emplace(_plan.PrepUnits(), _shuffled);
      }
      return;
    case MergeStage::Prep:
      _prep->Finish(unit.unit);
      if (_prep->Done() && _plan.Stage() == MergeStage::Work) {
        _work.emplace(_plan.Units(), _plan.Ivf(), _threads, _shuffled);
      }
      return;
    case MergeStage::Work:
      _work->Finish(unit.unit);
      return;
  }
}

uint64_t MergeStages::Memory(StageUnit unit) const noexcept {
  switch (unit.stage) {
    case MergeStage::Setup:
      return 0;
    case MergeStage::Prep:
      return _plan.PrepMemory(unit.unit);
    case MergeStage::Work:
      return _plan.UnitMemory(unit.unit);
  }
  SDB_UNREACHABLE();
}

bool RunStages(MergePlan& plan, const Workers& workers) {
  MergeStages stages{plan, workers.width};
  absl::Mutex mutex;
  bool failed = false;
  const auto ready = [&] {
    return failed || stages.Done() || stages.Pick() || !stages.Running();
  };
  ParallelFor(workers, workers.width, [&](size_t) {
    for (;;) {
      std::optional<StageUnit> unit;
      {
        absl::MutexLock lock{&mutex};
        if (!ready()) {
          duckdb::TaskScheduler::BlockingScope blocking;
          mutex.Await(absl::Condition(&ready));
        }
        if (failed || stages.Done()) {
          return;
        }
        unit = stages.Pick();
        SDB_ENSURE(unit, "a merge has units left but can start none");
        stages.Start(*unit);
      }
      bool ok = false;
      const absl::Cleanup finish = [&]() noexcept {
        absl::MutexLock lock{&mutex};
        stages.Finish(*unit);
        if (!ok) {
          failed = true;
          plan.Abort();
        }
      };
      const auto item = StartStageUnit(plan, *unit, workers.width);
      while (item->Step()) {
      }
      ok = !item->Failed();
    }
  });
  return !failed;
}

}  // namespace irs
