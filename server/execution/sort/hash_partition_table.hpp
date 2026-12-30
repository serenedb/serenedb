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

#include <limits>

#include "iresearch/types/hash.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

struct HashPartition {
  hash_t hash;
  idx_t count = 0;
  idx_t begin = 0;
};

class HashPartitionTable {
  static constexpr uint32_t EMPTY = std::numeric_limits<uint32_t>::max();

  struct Slot {
    hash_t hash = 0;
    uint32_t partition = EMPTY;
  };

 public:
  static constexpr idx_t BYTES_PER_PARTITION =
    sizeof(HashPartition) + 4 * sizeof(Slot);

  HashPartitionTable() : slots(INITIAL_SLOTS) {}

  uint32_t Find(const hash_t hash) {
    const auto partition = slots[SlotOf(hash)].partition;
    return partition != EMPTY ? partition : Add(hash);
  }
  void Prefetch(const hash_t hash) const {
    __builtin_prefetch(&slots[hash & (slots.size() - 1)]);
  }
  void Clear();

  irs::TrackedVector<HashPartition> partitions;

 private:
  static constexpr idx_t INITIAL_SLOTS = 256;

  idx_t SlotOf(const hash_t hash) const {
    const auto mask = slots.size() - 1;
    auto slot = hash & mask;
    while (slots[slot].partition != EMPTY && slots[slot].hash != hash) {
      slot = (slot + 1) & mask;
    }
    return slot;
  }
  uint32_t Add(hash_t hash);

  irs::TrackedVector<Slot> slots;
};

}  // namespace duckdb
