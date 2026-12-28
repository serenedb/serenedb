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

#include "iresearch/common/sorting/hash_partition_table.hpp"

namespace duckdb {

uint32_t HashPartitionTable::Add(const hash_t hash) {
  const auto partition = static_cast<uint32_t>(partitions.size());
  partitions.emplace_back(hash);
  if (partitions.size() * 2 > slots.size()) {
    slots.assign(slots.size() * 4, Slot());
    for (uint32_t i = 0; i < partition; ++i) {
      slots[SlotOf(partitions[i].hash)] = {partitions[i].hash, i};
    }
  }
  slots[SlotOf(hash)] = {hash, partition};
  return partition;
}

void HashPartitionTable::Clear() {
  partitions.clear();
  slots.assign(slots.size(), Slot());
}

}  // namespace duckdb
