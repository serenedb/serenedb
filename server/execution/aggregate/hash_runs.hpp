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

#include <absl/base/optimization.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/types/hash.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/size.hpp"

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
  static bool Joins(uint64_t run, uint64_t next) {
    return KeyOf(run) == KeyOf(next) &&
           LengthOf(run) + LengthOf(next) <= kLengthMask;
  }
  static size_t BinOf(uint64_t run) { return run >> 48; }
  static size_t PartOf(uint64_t run) { return run >> kLengthBits; }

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

  bool HasAny(HashRuns runs) const {
    uint8_t any = 0;
    size_t i = 0;
    for (; i + kBlock <= runs.size(); i += kBlock) {
      for (size_t j = 0; j < kBlock; ++j) {
        any |= _has[HashRun::BinOf(runs[i + j])];
      }
    }
    for (; i < runs.size(); ++i) {
      any |= _has[HashRun::BinOf(runs[i])];
    }
    return any != 0;
  }

  template<typename Use>
  IRS_FORCE_INLINE void ForEachIn(HashRuns runs, const Use& use) const {
    size_t i = 0;
    for (; i + kBlock <= runs.size(); i += kBlock) {
      if (HasAny(runs.subspan(i, kBlock))) {
        uint32_t hits = 0;
        for (size_t j = 0; j < kBlock; ++j) {
          hits |= uint32_t{_has[HashRun::BinOf(runs[i + j])]} << j;
        }
        for (; hits != 0; hits &= hits - 1) {
          use(i + static_cast<size_t>(std::countr_zero(hits)));
        }
      }
    }
    for (; i < runs.size(); ++i) {
      if (_has[HashRun::BinOf(runs[i])] != 0) {
        use(i);
      }
    }
  }

 private:
  static constexpr size_t kBlock = 8;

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

class KthCount {
 public:
  bool IsKnown() const { return Twice() != 0; }
  uint64_t Get() const { return Twice() / 2; }
  uint64_t LeftOut() const {
    const uint64_t twice = Twice();
    return twice == 0 ? 0 : (twice - 1) / 2;
  }
  void Raise(uint64_t count, bool leaves_ties) {
    const uint64_t twice = TwiceOf(count, leaves_ties);
    if (Twice() < twice) {
      _twice.fetch_max(twice, std::memory_order_relaxed);
    }
  }
  void Restart(uint64_t count, bool leaves_ties) {
    _twice.store(TwiceOf(count, leaves_ties), std::memory_order_relaxed);
  }

 private:
  static uint64_t TwiceOf(uint64_t count, bool leaves_ties) {
    return 2 * count + (leaves_ties ? 1 : 0);
  }
  uint64_t Twice() const { return _twice.load(std::memory_order_relaxed); }

  ABSL_CACHELINE_ALIGNED std::atomic<uint64_t> _twice{0};
};

class TopKeys {
 public:
  TopKeys(size_t limit, size_t most, KthCount& kth)
    : _limit{limit}, _most{most}, _kth{kth} {}

  template<typename ForEachChunk>
  void Count(const ForEachChunk& for_each_chunk);

  std::vector<KeyCount> Take() { return std::exchange(_found, {}); }

 private:
  class Loads {
   public:
    void Restart(size_t runs, size_t shift);
    void Add(HashRuns runs);
    size_t Select(HashRuns runs, uint64_t above, uint64_t* out) const;
    uint64_t Most() const;
    uint64_t Kth(size_t limit) const;

   private:
    static constexpr size_t kMostBins = size_t{1} << 17;
    static constexpr uint32_t kMostLoad = 65535;

    std::vector<uint16_t> _loads;
    size_t _shift = 0;
  };

  static constexpr std::array<size_t, 4> kShifts{24, 41, 33, 28};
  static constexpr size_t kFewRuns = 1024;

  void CountAbove(uint64_t above, uint64_t* runs, size_t count);
  void RaiseKth();
  void Keep();

  const size_t _limit;
  const size_t _most;
  KthCount& _kth;
  Loads _loads;
  Loads _finer;
  ScratchVector<uint64_t> _left;
  std::vector<KeyCount> _table;
  std::vector<KeyCount> _new;
  std::vector<KeyCount> _found;
  std::vector<uint64_t> _counts;
};

template<typename ForEachChunk>
void TopKeys::Count(const ForEachChunk& for_each_chunk) {
  size_t runs = 0;
  for_each_chunk([&](HashRuns chunk) { runs += chunk.size(); });
  if (runs == 0) {
    return;
  }
  _loads.Restart(runs, kShifts[0]);
  for_each_chunk([&](HashRuns chunk) { _loads.Add(chunk); });
  uint64_t above = _kth.IsKnown() ? _kth.LeftOut() : _loads.Kth(_limit) / 2;
  const uint64_t most = _loads.Most();
  while (most > above) {
    uint64_t* const left = RoomFor(_left, runs);
    size_t count = 0;
    for_each_chunk([&](HashRuns chunk) {
      count += _loads.Select(chunk, above, left + count);
    });
    CountAbove(above, left, count);
    RaiseKth();
    if (_kth.LeftOut() >= above) {
      break;
    }
    above = _kth.LeftOut();
  }
  Keep();
}

}  // namespace irs
