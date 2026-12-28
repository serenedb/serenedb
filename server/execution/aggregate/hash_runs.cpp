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

#include "server/execution/aggregate/hash_runs.hpp"

#include <absl/algorithm/container.h>

#include <bit>
#include <cstring>
#include <functional>
#include <iterator>

#include "iresearch/utils/sort/select.hpp"

namespace irs {

HashRunDivider::HashRunDivider(duckdb::Allocator& allocator, size_t parts,
                               size_t pass, size_t passes, size_t joined_bins)
  : _allocator{allocator},
    _pass{pass},
    _passes{passes},
    _pass_shift{static_cast<size_t>(std::countr_zero(parts))},
    _lines(parts),
    _open(parts),
    _join_slots(JoinSlotsFor(joined_bins)),
    _parts(parts) {
  for (size_t part = 0; part < parts; ++part) {
    _open[part] = _lines[part].runs.data();
  }
}

HashRuns HashRunDivider::OfPass(HashRuns runs) {
  if (_passes == 1) {
    return runs;
  }
  uint64_t* const own = RoomFor(_own, runs.size());
  const size_t shift = _pass_shift;
  const size_t mask = _passes - 1;
  const size_t pass = _pass;
  size_t count = 0;
  for (const uint64_t run : runs) {
    own[count] = run;
    count += ((HashRun::PartOf(run) >> shift) & mask) == pass;
  }
  return {own, count};
}

IRS_FORCE_INLINE void HashRunDivider::Put(uint64_t run, uint64_t** open,
                                          size_t mask) {
  const size_t part = HashRun::PartOf(run) & mask;
  uint64_t* const at = open[part];
  *at = run;
  open[part] = at + 1;
  if (reinterpret_cast<uintptr_t>(at + 1) % sizeof(Line) == 0) [[unlikely]] {
    open[part] = Empty(part);
  }
}

void HashRunDivider::Divide(HashRuns runs) {
  runs = OfPass(runs);
  uint64_t** const open = _open.data();
  const size_t mask = _parts.size() - 1;
  for (const uint64_t run : runs) {
    Put(run, open, mask);
  }
}

void HashRunDivider::Divide(HashRuns runs, const BinSet& joined,
                            bool takes_others) {
  runs = OfPass(runs);
  uint64_t** const open = _open.data();
  const size_t mask = _parts.size() - 1;
  uint64_t* const slots = _join_slots.data();
  const size_t slot_mask = _join_slots.size() - 1;
  const auto join = [&](uint64_t run) IRS_FORCE_INLINE {
    uint64_t& joined_run = slots[HashRun::BinOf(run) & slot_mask];
    if (HashRun::Join(joined_run, run)) {
      return;
    }
    if (joined_run != 0) {
      Put(joined_run, open, mask);
    }
    joined_run = run;
  };
  if (!takes_others) {
    joined.ForEachIn(runs, [&](size_t i) IRS_FORCE_INLINE { join(runs[i]); });
    return;
  }
  for (const uint64_t run : runs) {
    if (joined.Has(run)) {
      join(run);
    } else {
      Put(run, open, mask);
    }
  }
}

void HashRunDivider::Finish() {
  for (const uint64_t run : _join_slots) {
    if (run != 0) {
      Put(run, _open.data(), _parts.size() - 1);
    }
  }
  for (size_t part = 0; part < _parts.size(); ++part) {
    if (const auto left = _open[part] - _lines[part].runs.data(); left != 0) {
      Write(_parts[part], _lines[part], static_cast<size_t>(left));
    }
  }
}

IRS_NO_INLINE uint64_t* HashRunDivider::Empty(size_t part) {
  Write(_parts[part], _lines[part], kLine);
  return _lines[part].runs.data();
}

void HashRunDivider::Write(Part& to, const Line& line, size_t runs) {
  if (to.next == to.end) {
    Extend(to);
  }
  std::memcpy(to.next, line.runs.data(), sizeof(Line));
  to.next += runs;
}

void HashRunDivider::Extend(Part& part) {
  if (_room == _room_end) {
    _arenas.push_back(_allocator.Allocate(kArena * sizeof(uint64_t)));
    _room = reinterpret_cast<uint64_t*>(_arenas.back().get());
    _room_end = _room + kArena;
  }
  part.next = _room;
  part.end = _room += kChunk;
  part.chunks.push_back(part.next);
}

void TopKeys::Loads::Restart(size_t runs, size_t shift) {
  _loads.assign(std::min(std::bit_ceil(2 * runs), kMostBins), 0);
  _shift = shift;
}

void TopKeys::Loads::Add(HashRuns runs) {
  uint16_t* const loads = _loads.data();
  const size_t mask = _loads.size() - 1;
  const size_t shift = _shift;
  for (const uint64_t run : runs) {
    auto& load = loads[(run >> shift) & mask];
    load =
      static_cast<uint16_t>(std::min(load + HashRun::LengthOf(run), kMostLoad));
  }
}

size_t TopKeys::Loads::Select(HashRuns runs, uint64_t least,
                              uint64_t* out) const {
  const uint16_t* const loads = _loads.data();
  const size_t mask = _loads.size() - 1;
  const size_t shift = _shift;
  const uint64_t lowest = std::min<uint64_t>(least, kMostLoad);
  size_t count = 0;
  for (const uint64_t run : runs) {
    out[count] = run;
    count += loads[(run >> shift) & mask] >= lowest;
  }
  return count;
}

uint64_t TopKeys::Loads::Most() const {
  uint16_t most = 0;
  for (const uint16_t load : _loads) {
    most = std::max(most, load);
  }
  return most == kMostLoad ? ~uint64_t{0} : most;
}

uint64_t TopKeys::Loads::Kth(size_t limit) const {
  auto loads = _loads;
  const size_t at = std::min(limit, loads.size()) - 1;
  ordering::Select(loads.data(), loads.size(), at, std::greater{});
  return loads[at];
}

void TopKeys::CountFrom(uint64_t least, uint64_t* runs, size_t count) {
  for (size_t round = 1; round < kShifts.size() && count > kFewRuns; ++round) {
    _finer.Restart(count, kShifts[round]);
    _finer.Add({runs, count});
    count = _finer.Select({runs, count}, least, runs);
  }
  _table.assign(std::bit_ceil(count * 3 / 2 + 1), KeyCount{});
  const size_t mask = _table.size() - 1;
  for (const uint64_t run : HashRuns{runs, count}) {
    const uint64_t key = HashRun::KeyOf(run);
    size_t slot = (key >> 20) & mask;
    while (_table[slot].count != 0 && _table[slot].key != key) {
      slot = (slot + 1) & mask;
    }
    _table[slot].key = key;
    _table[slot].count += HashRun::LengthOf(run);
  }
  _new.clear();
  absl::c_copy_if(_table, std::back_inserter(_new),
                  [&](const KeyCount& slot) { return slot.count >= least; });
}

void TopKeys::RaiseFloor() {
  if (_new.empty() || _found.size() + _new.size() < _limit) {
    return;
  }
  _counts.clear();
  for (const auto& found : _found) {
    _counts.push_back(found.count);
  }
  for (const auto& found : _new) {
    _counts.push_back(found.count);
  }
  ordering::Select(_counts.data(), _counts.size(), _limit - 1, std::greater{});
  const uint64_t kth = _counts[_limit - 1];
  _floor.Raise(static_cast<int64_t>(kth),
               static_cast<size_t>(absl::c_count(_counts, kth)) >= _most);
}

void TopKeys::Keep() {
  if (_new.empty()) {
    return;
  }
  const auto kth = static_cast<uint64_t>(_floor.Proven());
  absl::c_move(_new, std::back_inserter(_found));
  _new.clear();
  std::erase_if(_found,
                [&](const KeyCount& found) { return found.count < kth; });
  if (_found.size() > _most) {
    const auto more = absl::c_partition(
      _found, [&](const KeyCount& found) { return found.count > kth; });
    _found.resize(std::max(static_cast<size_t>(more - _found.begin()), _most));
  }
}

}  // namespace irs
