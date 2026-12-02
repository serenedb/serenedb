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

#include "iresearch/index/merge/merge_work.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>
#include <absl/random/random.h>

#include <algorithm>

#include "iresearch/utils/assert.hpp"

namespace irs {

MergeWork::MergeWork(std::span<const MergeUnit> units, bool ivf,
                     size_t threads, bool shuffled)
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
      case MergeUnitKind::Column:
      case MergeUnitKind::ColumnCopy:
        _columns.push_back(unit);
        _columns_rem += work.cost;
        break;
      case MergeUnitKind::ColumnsFooter:
        _footer = unit;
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
        if (_part_of.size() <= work.part) {
          _part_of.resize(work.part + 1, kNone);
        }
        _part_of[work.part] = unit;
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
  SDB_ASSERT(_footer != kNone && _norms_commit != kNone && _index != kNone);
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
  return CostOf(_footer) + CostOf(_ann) +
         (_ivf ? PartsTail() : CostOf(_index));
}

std::optional<size_t> MergeWork::Pick() const {
  std::optional<size_t> best;
  uint64_t best_priority = 0;
  const auto consider = [&](size_t unit, uint64_t priority) {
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
  if (_column_next != _columns.size()) {
    const auto head = _columns[_column_next];
    consider(head, std::max(CostOf(head), _columns_rem / _threads) +
                     AfterColumns());
  }
  if (Is(_footer, State::Waiting) && _columns_left == 0) {
    consider(_footer, AfterColumns());
  }
  if (Is(_norms_commit, State::Waiting) && _norms_left == 0) {
    consider(_norms_commit, CostOf(_norms_commit) + PartsTail());
  }
  if (Is(_ann, State::Waiting) && Is(_footer, State::Done)) {
    consider(_ann, CostOf(_ann) + (_ivf ? PartsTail() : CostOf(_index)));
  }
  if (PostingsOpen()) {
    if (_part_next != _parts.size()) {
      const auto head = _parts[_part_next];
      consider(head, std::max(CostOf(head), _parts_rem / _threads) +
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
    case MergeUnitKind::Column:
    case MergeUnitKind::ColumnCopy:
      SDB_ASSERT(_columns[_column_next] == unit);
      ++_column_next;
      break;
    case MergeUnitKind::TermPart:
      SDB_ASSERT(_parts[_part_next] == unit);
      ++_part_next;
      break;
    case MergeUnitKind::Postings:
      SDB_ASSERT(_links[_link_next] == unit);
      ++_link_next;
      _link_running = true;
      break;
    case MergeUnitKind::ColumnsFooter:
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
    case MergeUnitKind::Column:
    case MergeUnitKind::ColumnCopy:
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
    case MergeUnitKind::ColumnsFooter:
    case MergeUnitKind::NormsCommit:
    case MergeUnitKind::Ann:
    case MergeUnitKind::Index:
      break;
  }
}

}  // namespace irs
