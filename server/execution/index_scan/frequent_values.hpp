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

#include <array>
#include <atomic>
#include <limits>
#include <memory>
#include <ranges>
#include <span>
#include <vector>

#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/hash.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace sdb::connector {

using EntryList = irs::ScratchVector<duckdb::sel_t>;

inline constexpr size_t kCountsAlignment = 64;

template<typename T, typename Match>
void MatchCounts(std::span<const T> counts, T least, T most, Match&& match) {
  using Lanes = irs::simd::Vec<T, 32 / sizeof(T)>;
  for (size_t entry = 0; entry < counts.size(); entry += kCountsAlignment) {
    uint64_t matched = 0;
    for (size_t i = 0; i != kCountsAlignment; i += irs::simd::kLanes<Lanes>) {
      const auto lanes = irs::simd::Load<Lanes>(counts.data() + entry + i);
      const uint64_t bits =
        irs::simd::MoveMask((lanes >= least) & (lanes <= most));
      matched |= bits << i;
    }
    match(entry, matched);
  }
}

template<typename T>
void ListEntries(std::span<const T> counts, EntryList& entries, T least,
                 T most = std::numeric_limits<T>::max()) {
  entries.resize(counts.size() + kCountsAlignment);
  auto* end = entries.data();
  MatchCounts(counts, least, most, [&](size_t first, uint64_t matched) {
    end = irs::MaterializeWords(static_cast<duckdb::sel_t>(first), &matched, 1,
                                end);
  });
  entries.resize(end - entries.data());
}

struct CountedValue {
  CountedValue* next;
  duckdb::hash_t hash;
  duckdb::string_t value;
  std::atomic_uint64_t count;
};

struct CountedList {
  uint32_t seg;
  uint32_t block;
  uint64_t rows_seen;
  uint64_t texts;
  uint64_t text_size;
};

struct CountedBlock {
  static constexpr uint32_t kMost = std::numeric_limits<uint8_t>::max();

  uint32_t seg = 0;
  uint32_t block = 0;
  std::span<uint8_t> counts;
  uint64_t text_size = 0;
  double weight = 0;
  uint32_t values = 0;
  uint32_t least_added = kMost;
  uint32_t threshold = 1;
};

class FrequentValues {
 public:
  FrequentValues(duckdb::ClientContext& context, uint64_t limit,
                 uint64_t minimum, uint64_t rows, uint64_t blocks,
                 uint64_t counted, uint64_t plain, uint32_t workers);

  static uint64_t ChosenAtOnce(uint64_t limit, uint64_t values) noexcept {
    return values / kValuesPerChoice < limit ? 0 : 2 * limit;
  }

  std::span<CountedBlock> Blocks() noexcept { return _blocks; }
  std::span<CountedValue* const> Candidates() const noexcept {
    return _candidates;
  }

  uint64_t Vectors() const noexcept {
    return _values.load(std::memory_order_relaxed) / STANDARD_VECTOR_SIZE;
  }
  bool GivesUp() const noexcept {
    return _way.load(std::memory_order_relaxed) == Way::PassOn;
  }

  uint64_t Add(uint32_t worker, const duckdb::Vector& values,
               const duckdb::Vector& counts);
  bool AddBlock(uint32_t worker, const CountedList& list,
                std::span<const uint32_t> counts, EntryList& chosen);
  bool SetThresholds();
  void ListFrequent(CountedBlock& block, EntryList& entries) const;
  bool FindCandidates();
  void ListOpen(std::vector<CountedValue*>& open,
                std::vector<duckdb::string_t>& texts) const;
  void AddFound(const CountedBlock& block, std::span<CountedValue* const> open,
                std::span<const uint32_t> entries);

 private:
  static constexpr uint64_t kValuesPerChoice = 32;
  static constexpr uint64_t kMostPerSlot = 8;
  static constexpr uint64_t kRowsPerChoice = 48;
  static constexpr uint64_t kRowsPerAdded = 64;
  static constexpr uint32_t kFewValues = 64;
  static constexpr uint64_t kMemoryShares = 4;

  enum class Way : uint8_t {
    Open,
    AddFew,
    Choose,
    PassOn,
  };

  struct ABSL_CACHELINE_ALIGNED Worker {
    explicit Worker(duckdb::Allocator& allocator) : arena{allocator} {}

    duckdb::ArenaAllocator arena;
    uint64_t bytes = 0;
    uint64_t rows = 0;
    std::vector<CountedBlock> blocks;
    std::vector<CountedValue*> values;
    std::vector<CountedValue*> listed;
  };

  static constexpr size_t kSlotsPerPage = 512;
  using Page = std::array<std::atomic<CountedValue*>, kSlotsPerPage>;

  Worker& Own(uint32_t worker);
  auto Workers() const {
    return _workers | std::views::filter([](const auto& worker) {
             return static_cast<bool>(worker);
           }) |
           std::views::transform(
             [](const auto& worker) -> Worker& { return *worker; });
  }
  std::atomic<CountedValue*>& Slot(Worker& worker, duckdb::hash_t hash);
  void Add(Worker& worker, duckdb::string_t value, uint64_t count);
  void CheckRoom(Worker& worker, uint64_t added);
  bool HasRoom(uint64_t bytes);
  bool HasRoomFor(double values, double text_size, uint64_t counts);
  void ReserveFor(uint64_t bytes);
  void ReserveUsed();
  Way FindWay(uint64_t rows, uint64_t values, const CountedList& list,
              uint64_t counts);
  uint32_t LeastChosen(std::span<const uint8_t> counts, uint32_t values) const;
  double ShareAdded(double left_out_per_weight) const;
  uint64_t LeastToWin() const;
  void ListFrom(uint64_t least);
  void Reserve(uint64_t slots);
  void ListCandidates(uint64_t least);

  const uint64_t _limit;
  const uint64_t _minimum;
  const uint64_t _rows;
  const uint64_t _blocks_to_count;
  const uint64_t _rows_to_count;
  const uint64_t _plain;
  duckdb::ClientContext& _context;
  const std::unique_ptr<duckdb::TemporaryMemoryState> _memory;
  duckdb::Allocator& _allocator;
  std::vector<std::unique_ptr<Worker>> _workers;
  std::unique_ptr<std::atomic<Page*>[]> _pages;
  uint32_t _shift = 64;
  std::vector<CountedBlock> _blocks;
  std::vector<CountedValue*> _candidates;
  uint64_t _least = 0;
  uint64_t _least_listed = 2;
  ABSL_CACHELINE_ALIGNED std::atomic_uint64_t _values{0};
  std::atomic_uint64_t _bytes{0};
  std::atomic_uint64_t _unsearched{0};
  std::atomic<Way> _way{Way::Open};
};

}  // namespace sdb::connector
