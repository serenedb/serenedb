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

#include <bit>
#include <cstring>

namespace irs {

IRS_NO_INLINE size_t BinSet::NextBlock(const uint64_t* runs, size_t block,
                                       size_t blocks) const {
  while (block < blocks && !HasAny(runs + block * kBlock)) {
    ++block;
  }
  return block;
}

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
    AddLoad(loads[(run >> shift) & mask], HashRun::LengthOf(run));
  }
}

bool TopKeys::Loads::Reach(uint64_t least) const {
  uint16_t most = 0;
  for (const uint16_t load : _loads) {
    most = std::max(most, load);
  }
  return most >= std::min(least, kMostLoad);
}

size_t TopKeys::Loads::Select(HashRuns runs, LoadRange taken,
                              uint64_t* out) const {
  const uint16_t* const loads = _loads.data();
  const size_t mask = _loads.size() - 1;
  const size_t shift = _shift;
  const uint64_t low = std::min(taken.low, kMostLoad);
  const uint64_t width = taken.high > low ? taken.high - low : 0;
  size_t count = 0;
  for (const uint64_t run : runs) {
    out[count] = run;
    count += loads[(run >> shift) & mask] - low < width;
  }
  return count;
}

void TopKeys::CountExactly(uint64_t least, uint64_t* runs, size_t count,
                           size_t parts) {
  const size_t rounds = least == 1 ? 1 : kShifts.size();
  for (size_t round = 1; round < rounds && count > kFewRuns; ++round) {
    _finer.Restart(count, kShifts[round]);
    _finer.Add({runs, count});
    count = _finer.Select(
      {runs, count},
      {.low = least, .high = std::numeric_limits<uint64_t>::max()}, runs);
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
  const size_t known = _candidates.Size();
  for (const KeyCount& slot : _table) {
    if (slot.count >= least) {
      _candidates.Add(slot);
    }
  }
  if (_candidates.Size() != known && _candidates.CanRaiseFloor()) {
    CompactCounts(_candidates, parts);
  }
}

}  // namespace irs
