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
#include <utility>

#include "iresearch/utils/hash/probe.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/sort/select.hpp"

namespace irs {
namespace {

template<typename Use>
IRS_FORCE_INLINE void ForEachChunk(std::span<const HashRuns> chunks,
                                   const Use& use) {
  static constexpr size_t kAhead = 2;
  for (size_t i = 0; i < chunks.size(); ++i) {
    if (i + kAhead < chunks.size()) {
      const auto next = chunks[i + kAhead];
      for (size_t at = 0; at < next.size();
           at += ABSL_CACHELINE_SIZE / sizeof(uint64_t)) {
        __builtin_prefetch(next.data() + at);
      }
    }
    use(chunks[i]);
  }
}

}  // namespace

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
    _open(parts),
    _join_slots(JoinSlotsFor(joined_bins)),
    _chunks(parts) {}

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
  uint64_t* at = open[part];
  if (reinterpret_cast<uintptr_t>(at) % kChunkBytes == 0) [[unlikely]] {
    at = NewChunk(part);
  }
  *at = run;
  open[part] = at + 1;
}

void HashRunDivider::Divide(HashRuns runs) {
  runs = OfPass(runs);
  uint64_t** const open = _open.data();
  const size_t mask = _chunks.size() - 1;
  for (const uint64_t run : runs) {
    Put(run, open, mask);
  }
}

void HashRunDivider::Divide(HashRuns runs, const BinSet& taken,
                            const BinSet& joined) {
  static constexpr size_t kTogether = 256;
  runs = OfPass(runs);
  uint64_t** const open = _open.data();
  const size_t mask = _chunks.size() - 1;
  std::array<uint64_t, 2 * kTogether> alone;
  std::array<uint64_t, 2 * kTogether> to_join;
  size_t alone_count = 0;
  size_t join_count = 0;
  const auto divide = [&] {
    for (const uint64_t run : HashRuns{alone.data(), alone_count}) {
      Put(run, open, mask);
    }
    Join({to_join.data(), join_count});
    alone_count = 0;
    join_count = 0;
  };
  taken.ForEachBlockIn(runs, [&](size_t begin, size_t end) IRS_FORCE_INLINE {
    for (size_t i = begin; i < end; ++i) {
      const uint64_t run = runs[i];
      const bool joins = joined.Has(run);
      alone[alone_count] = run;
      to_join[join_count] = run;
      alone_count += taken.Has(run) && !joins;
      join_count += joins;
    }
    if (std::max(alone_count, join_count) >= kTogether) {
      divide();
    }
  });
  divide();
}

void HashRunDivider::Join(HashRuns runs) {
  uint64_t** const open = _open.data();
  const size_t mask = _chunks.size() - 1;
  uint64_t* const slots = _join_slots.data();
  const size_t slot_mask = _join_slots.size() - 1;
  for (const uint64_t run : runs) {
    uint64_t& joined = slots[HashRun::BinOf(run) & slot_mask];
    if (HashRun::Join(joined, run)) {
      continue;
    }
    if (joined != 0) {
      Put(joined, open, mask);
    }
    joined = run;
  }
}

void HashRunDivider::Finish() {
  for (const uint64_t run : _join_slots) {
    if (run != 0) {
      Put(run, _open.data(), _chunks.size() - 1);
    }
  }
}

void HashRunDivider::AddChunksOf(size_t part,
                                 std::vector<HashRuns>& chunks) const {
  if (_chunks[part].empty()) {
    return;
  }
  for (const uint64_t* const chunk : _chunks[part]) {
    chunks.emplace_back(chunk, kChunk);
  }
  chunks.back() = {_chunks[part].back(), _open[part]};
}

IRS_NO_INLINE uint64_t* HashRunDivider::NewChunk(size_t part) {
  if (_room == _room_end) {
    _arenas.push_back(
      _allocator.Allocate(kArena * sizeof(uint64_t) + kChunkBytes));
    _room = std::bit_cast<uint64_t*>(duckdb::AlignValue<uintptr_t, kChunkBytes>(
      std::bit_cast<uintptr_t>(_arenas.back().get())));
    _room_end = _room + kArena;
  }
  _chunks[part].push_back(std::exchange(_room, _room + kChunk));
  return _chunks[part].back();
}

void KeyCounter::Count(size_t part, int part_bits,
                       std::span<const HashRuns> chunks) {
  const size_t runs = absl::c_accumulate(
    chunks, size_t{0},
    [](size_t sum, HashRuns chunk) { return sum + chunk.size(); });
  if (runs == 0) {
    return;
  }
  _loads.Restart(runs, kShifts[0]);
  ForEachChunk(chunks, [&](HashRuns chunk) { _loads.Add(chunk); });
  const auto count_taken = [&] {
    const uint64_t least = LeastCount(part, part_bits);
    const auto taken = _rounds.Taken(least);
    if (!_loads.Reach(taken.low)) {
      return;
    }
    uint64_t* const left = RoomFor(_left, runs);
    size_t count = 0;
    ForEachChunk(chunks, [&](HashRuns chunk) {
      count += _loads.Select(chunk, taken, left + count);
    });
    CountExactly(least, left, count, part_bits);
  };
  _rounds.TakeAll();
  if (LeastCount(part, part_bits) == 1 &&
      _rounds.Start(_loads.All(), _top.Most(), 0)) {
    count_taken();
    _rounds.TakeRest();
  }
  count_taken();
}

void KeyCounter::Loads::Restart(size_t runs, size_t shift) {
  _loads.assign(std::min(std::bit_ceil(2 * runs), kMostBins), 0);
  _shift = shift;
}

void KeyCounter::Loads::Add(HashRuns runs) {
  uint16_t* const loads = _loads.data();
  const size_t mask = _loads.size() - 1;
  const size_t shift = _shift;
  for (const uint64_t run : runs) {
    auto& load = loads[(run >> shift) & mask];
    load = static_cast<uint16_t>(
      std::min<uint64_t>(load + HashRun::LengthOf(run), kMostLoad));
  }
}

bool KeyCounter::Loads::Reach(uint64_t least) const {
  uint16_t most = 0;
  for (const uint16_t load : _loads) {
    most = std::max(most, load);
  }
  return most >= std::min(least, kMostLoad);
}

size_t KeyCounter::Loads::Select(HashRuns runs, LoadRange taken,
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

void TopKeys::TakeFrom(TopKeys& other) {
  _keys.append_range(std::exchange(other._keys, {}));
}

void TopKeys::KeepBest() {
  if (!IsFull()) {
    return;
  }
  const auto rank_of_nth = [&](size_t n) {
    ordering::Select(
      _keys.data(), _keys.size(), n - 1,
      [](const RankedKey& l, const RankedKey& r) { return l.rank > r.rank; });
    return _keys[n - 1].rank;
  };
  uint64_t least = KeyRank::LowestOf(KeyRank::CountOf(rank_of_nth(_places)));
  if (_keys.size() > _most) {
    least = std::max(least, rank_of_nth(_most));
  }
  std::erase_if(_keys, [&](const RankedKey& key) { return key.rank < least; });
  if (Floor() < least) {
    _floor.fetch_max(least, std::memory_order_relaxed);
  }
}

uint64_t KeyCounter::LeastCount(size_t part, int part_bits) const {
  const uint64_t floor = _top.Floor();
  const uint64_t count = KeyRank::CountOf(floor);
  const uint64_t first_place = std::rotr(uint64_t{part}, part_bits);
  return count + (KeyRank::Of(count, first_place) < floor);
}

void KeyCounter::CountExactly(uint64_t least, uint64_t* runs, size_t count,
                              int part_bits) {
  const size_t rounds = least == 1 ? 1 : kShifts.size();
  for (size_t round = 1; round < rounds && count > kFewRuns; ++round) {
    _finer.Restart(count, kShifts[round]);
    _finer.Add({runs, count});
    const size_t before = count;
    count = _finer.Select(
      {runs, count},
      {.low = least, .high = std::numeric_limits<uint64_t>::max()}, runs);
    if (count > before - before / 8) {
      break;
    }
  }
  const size_t slots = std::bit_ceil(count * 3 / 2 + 1);
  _table.assign(slots, KeyCount{});
  KeyCount* const table = _table.data();
  for (const uint64_t run : HashRuns{runs, count}) {
    const uint64_t key = HashRun::KeyOf(run);
    auto& slot =
      table[ProbeSlots(slots, key >> 20, [&](size_t at) IRS_FORCE_INLINE {
        return table[at].count == 0 || table[at].key == key;
      })];
    slot.key = key;
    slot.count += HashRun::LengthOf(run);
  }
  const size_t known = _top.Keys().size();
  for (const KeyCount& slot : _table) {
    if (slot.count >= least) {
      _top.Add({slot.key, KeyRank::Of(slot.count, HashRun::PartFirst(
                                                    slot.key, part_bits))});
    }
  }
  if (_top.Keys().size() != known) {
    _top.KeepBest();
  }
}

}  // namespace irs
