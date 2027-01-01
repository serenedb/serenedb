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

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/size.hpp"
#include "server/execution/aggregate/heaviest_first.hpp"

namespace irs {

class HashRun {
 public:
  static constexpr size_t kBins = size_t{1} << 16;

  static uint64_t Of(duckdb::hash_t hash, size_t length) {
    return (hash & ~kLengthMask) | length;
  }
  static uint32_t LengthOf(uint64_t run) {
    return static_cast<uint32_t>(run & kLengthMask);
  }
  static uint64_t KeyOf(uint64_t run) { return run | kLengthMask; }
  static bool Join(uint64_t& run, uint64_t next) {
    const uint64_t sum = run + LengthOf(next);
    if (((run ^ next) | (sum ^ next)) > kLengthMask) {
      return false;
    }
    run = sum;
    return true;
  }
  static size_t BinOf(uint64_t run) { return run >> 48; }
  static size_t PartOf(uint64_t run) { return run >> kLengthBits; }
  static uint64_t PartFirst(uint64_t key, int part_bits) {
    return std::rotr(key, static_cast<int>(kLengthBits) + part_bits);
  }

 private:
  static constexpr size_t kLengthBits = 12;
  static constexpr uint64_t kLengthMask = (uint64_t{1} << kLengthBits) - 1;
  static_assert(STANDARD_VECTOR_SIZE <= kLengthMask);
};

using HashRuns = std::span<const uint64_t>;

class BinSet {
 public:
  void Set(size_t bin, uint8_t kind) { _kinds[bin] = kind; }
  uint8_t KindOf(uint64_t run) const { return _kinds[HashRun::BinOf(run)]; }

  template<typename Use>
  IRS_FORCE_INLINE void ForEachIn(HashRuns runs, const Use& use) const {
    const size_t blocks = runs.size() / kBlock;
    for (size_t block = 0; block < blocks; ++block) {
      if (!HasAny(runs.data() + block * kBlock)) {
        block = NextBlock(runs.data(), block + 1, blocks);
        if (block == blocks) {
          break;
        }
      }
      for (size_t i = block * kBlock; i < (block + 1) * kBlock; ++i) {
        if (KindOf(runs[i]) != 0) {
          use(i);
        }
      }
    }
    for (size_t i = blocks * kBlock; i < runs.size(); ++i) {
      if (KindOf(runs[i]) != 0) {
        use(i);
      }
    }
  }

 private:
  static constexpr size_t kBlock = 8;

  bool HasAny(const uint64_t* block) const {
    uint8_t any = 0;
    for (size_t i = 0; i < kBlock; ++i) {
      any |= KindOf(block[i]);
    }
    return any != 0;
  }
  size_t NextBlock(const uint64_t* runs, size_t block, size_t blocks) const;

  std::array<uint8_t, HashRun::kBins> _kinds{};
};

class HashRunDivider {
 public:
  enum Kind : uint8_t {
    kLeftOut,
    kTaken,
    kJoined,
  };

  HashRunDivider(duckdb::Allocator& allocator, size_t parts, size_t pass,
                 size_t passes, size_t joined_bins);

  static size_t BytesFor(size_t runs, size_t parts, size_t joined_bins,
                         size_t threads) {
    return (runs + threads * JoinSlotsFor(joined_bins)) * sizeof(uint64_t) +
           threads * parts * kChunkBytes;
  }

  void Divide(HashRuns runs);
  void Divide(HashRuns runs, const BinSet& bins, bool takes_all);
  void Finish();

  template<typename Use>
  IRS_FORCE_INLINE void ForEachChunk(size_t part, const Use& use) const {
    const auto& chunks = _chunks[part];
    for (size_t i = 0; i < chunks.size(); ++i) {
      const uint64_t* const begin = chunks[i];
      use(
        HashRuns{begin, i + 1 == chunks.size() ? _open[part] : begin + kChunk});
    }
  }

 private:
  static constexpr size_t kChunk = 128;
  static constexpr size_t kChunkBytes = kChunk * sizeof(uint64_t);
  static constexpr size_t kArena = size_t{1} << 15;

  static size_t JoinSlotsFor(size_t joined_bins) {
    static constexpr size_t kSlotsPerBin = 32;
    return joined_bins == 0
             ? 0
             : std::min(std::bit_ceil(kSlotsPerBin * joined_bins),
                        HashRun::kBins);
  }

  HashRuns OfPass(HashRuns runs);
  void Put(uint64_t run, uint64_t** open, size_t mask);
  uint64_t* NewChunk(size_t part);

  duckdb::Allocator& _allocator;
  const size_t _pass;
  const size_t _passes;
  const size_t _pass_shift;
  ScratchVector<uint64_t> _own;
  std::vector<uint64_t*> _open;
  std::vector<uint64_t> _join_slots;
  std::vector<std::vector<uint64_t*>> _chunks;
  std::vector<duckdb::AllocatedData> _arenas;
  uint64_t* _room = nullptr;
  uint64_t* _room_end = nullptr;
};

class KeyRank {
 public:
  static uint64_t Of(uint64_t count, uint64_t place) {
    return LowestOf(count) | ~place >> (11 + std::bit_width(count));
  }
  static uint64_t LowestOf(uint64_t count) {
    return std::bit_cast<uint64_t>(static_cast<double>(count));
  }
  static uint64_t CountOf(uint64_t rank) {
    return static_cast<uint64_t>(std::bit_cast<double>(rank));
  }
};

struct RankedKey {
  uint64_t key;
  uint64_t rank;
};

class TopKeys {
 public:
  TopKeys(std::atomic<uint64_t>& floor, size_t limit, size_t spare)
    : _floor{floor}, _limit{limit}, _most{limit + spare} {}

  uint64_t Floor() const { return _floor.load(std::memory_order_relaxed); }
  size_t Most() const { return _most; }
  bool ReachLimit() const { return _keys.size() >= _limit; }
  std::span<const RankedKey> Keys() const { return _keys; }

  void Add(RankedKey key) {
    static constexpr size_t kGrowth = 4;
    if (key.rank < Floor()) {
      return;
    }
    _keys.push_back(key);
    if (_keys.size() == kGrowth * _most) {
      KeepBest();
    }
  }
  void TakeFrom(TopKeys& other);
  void KeepBest();

 private:
  std::atomic<uint64_t>& _floor;
  const size_t _limit;
  const size_t _most;
  std::vector<RankedKey> _keys;
};

class KeyCounter {
 public:
  KeyCounter(std::atomic<uint64_t>& floor, size_t limit, size_t spare)
    : _top{floor, limit, spare} {}

  template<typename ForEachChunk>
  void Count(size_t part, int part_bits, const ForEachChunk& for_each_chunk);

  TopKeys& Top() { return _top; }

 private:
  class Loads {
   public:
    void Restart(size_t runs, size_t shift);
    void Add(HashRuns runs);
    std::span<const uint16_t> All() const { return _loads; }
    bool Reach(uint64_t least) const;
    size_t Select(HashRuns runs, LoadRange taken, uint64_t* out) const;

   private:
    static constexpr size_t kMostBins = size_t{1} << 17;
    static constexpr uint64_t kMostLoad = std::numeric_limits<uint16_t>::max();

    std::vector<uint16_t> _loads;
    size_t _shift = 0;
  };

  struct KeyCount {
    uint64_t key;
    uint64_t count;
  };

  static constexpr std::array<size_t, 4> kShifts{24, 41, 33, 28};
  static constexpr size_t kFewRuns = 1024;

  uint64_t LeastCount(size_t part, int part_bits) const;
  void CountExactly(uint64_t least, uint64_t* runs, size_t count,
                    int part_bits);

  TopKeys _top;
  Loads _loads;
  Loads _finer;
  HeaviestFirst<uint16_t> _rounds;
  ScratchVector<uint64_t> _left;
  std::vector<KeyCount> _table;
};

template<typename ForEachChunk>
void KeyCounter::Count(size_t part, int part_bits,
                       const ForEachChunk& for_each_chunk) {
  size_t runs = 0;
  for_each_chunk([&](HashRuns chunk) { runs += chunk.size(); });
  if (runs == 0) {
    return;
  }
  _loads.Restart(runs, kShifts[0]);
  for_each_chunk([&](HashRuns chunk) { _loads.Add(chunk); });
  const auto count_taken = [&] {
    const uint64_t least = LeastCount(part, part_bits);
    const auto taken = _rounds.Taken(least);
    if (!_loads.Reach(taken.low)) {
      return;
    }
    uint64_t* const left = RoomFor(_left, runs);
    size_t count = 0;
    for_each_chunk([&](HashRuns chunk) {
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

}  // namespace irs
