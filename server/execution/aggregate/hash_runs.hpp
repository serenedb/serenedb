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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/types/hash.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/size.hpp"
#include "server/execution/aggregate/top_amounts.hpp"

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
  void Set(size_t bin, bool has) { _has[bin] = has; }
  bool Has(uint64_t run) const { return _has[HashRun::BinOf(run)] != 0; }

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
        if (Has(runs[i])) {
          use(i);
        }
      }
    }
    for (size_t i = blocks * kBlock; i < runs.size(); ++i) {
      if (Has(runs[i])) {
        use(i);
      }
    }
  }

 private:
  static constexpr size_t kBlock = 8;

  bool HasAny(const uint64_t* block) const {
    uint8_t any = 0;
    for (size_t i = 0; i < kBlock; ++i) {
      any |= _has[HashRun::BinOf(block[i])];
    }
    return any != 0;
  }
  size_t NextBlock(const uint64_t* runs, size_t block, size_t blocks) const;

  std::array<uint8_t, HashRun::kBins> _has{};
};

class HashRunDivider {
 public:
  HashRunDivider(duckdb::Allocator& allocator, size_t parts, size_t pass,
                 size_t passes, size_t joined_bins);

  static size_t BytesFor(size_t runs, size_t parts, size_t joined_bins,
                         size_t threads) {
    return (runs + threads * JoinSlotsFor(joined_bins)) * sizeof(uint64_t) +
           threads * parts * (sizeof(Line) + kChunk * sizeof(uint64_t));
  }

  void Divide(HashRuns runs);
  void Divide(HashRuns runs, const BinSet& joined, bool takes_others);
  void Finish();

  template<typename Use>
  IRS_FORCE_INLINE void ForEachChunk(size_t part, const Use& use) const {
    const auto& from = _parts[part];
    for (size_t i = 0; i < from.chunks.size(); ++i) {
      const uint64_t* const begin = from.chunks[i];
      use(HashRuns{begin,
                   i + 1 == from.chunks.size() ? from.next : begin + kChunk});
    }
  }

 private:
  static constexpr size_t kLine = 8;
  static constexpr size_t kChunk = 128;
  static constexpr size_t kArena = size_t{1} << 15;

  struct alignas(64) Line {
    std::array<uint64_t, kLine> runs;
  };
  struct Part {
    uint64_t* next = nullptr;
    uint64_t* end = nullptr;
    std::vector<uint64_t*> chunks;
  };

  static size_t JoinSlotsFor(size_t joined_bins) {
    static constexpr size_t kSlotsPerBin = 32;
    return joined_bins == 0
             ? 0
             : std::min(std::bit_ceil(kSlotsPerBin * joined_bins),
                        HashRun::kBins);
  }

  HashRuns OfPass(HashRuns runs);
  void Put(uint64_t run, uint64_t** open, size_t mask);
  uint64_t* Empty(size_t part);
  void Write(Part& to, const Line& line, size_t runs);
  void Extend(Part& part);

  duckdb::Allocator& _allocator;
  const size_t _pass;
  const size_t _passes;
  const size_t _pass_shift;
  ScratchVector<uint64_t> _own;
  ScratchVector<Line> _lines;
  std::vector<uint64_t*> _open;
  std::vector<uint64_t> _join_slots;
  std::vector<Part> _parts;
  std::vector<duckdb::AllocatedData> _arenas;
  uint64_t* _room = nullptr;
  uint64_t* _room_end = nullptr;
};

struct KeyCount {
  uint64_t key;
  uint64_t count;
};

using KeyCandidates = TopCandidates<KeyCount>;

inline void CompactCounts(KeyCandidates& candidates, size_t parts) {
  const auto place = [bits = std::countr_zero(parts)](const KeyCount& key) {
    return HashRun::PartFirst(key.key, bits);
  };
  candidates.Compact(
    [](std::span<const KeyCount> keys, int64_t* counts) {
      absl::c_transform(keys, counts, [](const KeyCount& key) {
        return static_cast<int64_t>(key.count);
      });
    },
    false,
    [&](const KeyCount& l, const KeyCount& r) { return place(l) < place(r); });
}

class TopKeys {
 public:
  TopKeys(size_t limit, size_t spare_ties, TopFloor& floor)
    : _most_ties{limit + spare_ties},
      _floor{floor},
      _candidates{floor, limit, spare_ties, true} {}

  template<typename ForEachChunk>
  void Count(size_t part, size_t parts, const ForEachChunk& for_each_chunk);

  KeyCandidates& Candidates() { return _candidates; }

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

  static constexpr std::array<size_t, 4> kShifts{24, 41, 33, 28};
  static constexpr size_t kFewRuns = 1024;

  uint64_t LeastKept(size_t part) const {
    return static_cast<uint64_t>(
      std::max(_floor.LeastKept(part), _candidates.LeastKept()));
  }
  void CountExactly(uint64_t least, uint64_t* runs, size_t count, size_t parts);

  const size_t _most_ties;
  TopFloor& _floor;
  Loads _loads;
  Loads _finer;
  HeaviestFirst<uint16_t> _rounds;
  ScratchVector<uint64_t> _left;
  std::vector<KeyCount> _table;
  KeyCandidates _candidates;
};

template<typename ForEachChunk>
void TopKeys::Count(size_t part, size_t parts,
                    const ForEachChunk& for_each_chunk) {
  size_t runs = 0;
  for_each_chunk([&](HashRuns chunk) { runs += chunk.size(); });
  if (runs == 0) {
    return;
  }
  _candidates.StartPart(part);
  _loads.Restart(runs, kShifts[0]);
  for_each_chunk([&](HashRuns chunk) { _loads.Add(chunk); });
  const auto count_taken = [&] {
    const uint64_t least = LeastKept(part);
    const auto taken = _rounds.Taken(least);
    if (!_loads.Reach(taken.low)) {
      return;
    }
    uint64_t* const left = RoomFor(_left, runs);
    size_t count = 0;
    for_each_chunk([&](HashRuns chunk) {
      count += _loads.Select(chunk, taken, left + count);
    });
    CountExactly(least, left, count, parts);
  };
  _rounds.TakeAll();
  if (LeastKept(part) == 1 && _rounds.Start(_loads.All(), _most_ties, 0)) {
    count_taken();
    _rounds.TakeRest();
  }
  count_taken();
}

}  // namespace irs
