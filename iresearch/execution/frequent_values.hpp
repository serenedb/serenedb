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

#include <atomic>
#include <limits>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/utils/default_init_allocator.hpp"

namespace duckdb {

struct CountedValue {
  CountedValue* next;
  hash_t hash;
  string_t value;
  std::atomic<uint64_t> count;
};

struct CountedBlock {
  static constexpr uint32_t MAXIMUM = std::numeric_limits<uint8_t>::max();

  uint64_t source;
  std::span<uint8_t> counts;
  idx_t values = 0;
  double weight = 0;
  uint32_t added = MAXIMUM;
};

class FrequentValues {
 public:
  struct Worker {
    explicit Worker(Allocator& allocator) : arena(allocator) {}

    ArenaAllocator arena;
    std::vector<CountedBlock> blocks;
    std::vector<CountedValue*> values;
    irs::ScratchVector<sel_t> entries;
  };

  FrequentValues(ClientContext& context, idx_t limit, uint64_t minimum,
                 idx_t values, idx_t workers);

  Worker& GetWorker(idx_t worker) { return *workers[worker]; }
  bool HasRoom(const Worker& worker) {
    if (worker.arena.AllocationSize() > share) {
      GiveUp();
    }
    return !full.load(std::memory_order_relaxed);
  }
  void GiveUp() { full.store(true, std::memory_order_relaxed); }
  void Miss(uint64_t rows) {
    if (missed.fetch_add(rows, std::memory_order_relaxed) + rows >
        VALUES_PER_SLOT << (64 - shift)) {
      GiveUp();
    }
  }
  void AddMissed(uint64_t rows) {
    missed.fetch_sub(rows, std::memory_order_relaxed);
  }
  void Add(Worker& worker, string_t value, uint64_t count);

  void AddBlock(Worker& worker, uint64_t source,
                std::span<const uint32_t> counts);
  bool Cut();
  void PickFrequent(Worker& worker, CountedBlock& block) const;
  bool FindCandidates();
  void AddFound(const CountedBlock& block, const uint32_t entries[]);

  std::vector<CountedBlock> blocks;
  std::vector<CountedValue*> candidates;
  std::vector<string_t> candidate_values;

 private:
  static constexpr idx_t VALUES_PER_PICK = 32;
  static constexpr idx_t VALUES_PER_SLOT = 8;
  static constexpr idx_t FEW_VALUES = 64;

  uint32_t LeastFrequent(const CountedBlock& block) const {
    return uint32_t(std::min(scale * block.weight,
                             double(CountedBlock::MAXIMUM - 1))) +
           1;
  }
  uint32_t KthLargest(const CountedBlock& block) const;
  uint64_t Floor() const;
  void Reserve(idx_t values);
  void ListCandidates(uint64_t floor);

  const idx_t limit;
  const uint64_t minimum;
  const std::unique_ptr<TemporaryMemoryState> memory;
  const idx_t share;
  std::atomic_bool full = false;
  std::vector<std::unique_ptr<Worker>> workers;
  std::unique_ptr<std::atomic<CountedValue*>[]> buckets;
  idx_t shift = 0;
  double scale = 0;
  std::atomic<uint64_t> missed = 0;
};

}  // namespace duckdb
