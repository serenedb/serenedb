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

#include "iresearch/parallel/sharded_counter.hpp"

#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

void ShardedCounter::Add(idx_t count) {
  const auto shard =
    (TaskScheduler::GetEstimatedCPUId() / CPUS_PER_SHARD) % SHARD_COUNT;
  shards[shard].fetch_add(count, std::memory_order_relaxed);
}

idx_t ShardedCounter::GetTotal() const {
  idx_t total = 0;
  for (const auto& shard : shards) {
    total += shard.load(std::memory_order_relaxed);
  }
  return total;
}

void ShardedCounter::Reset() {
  for (auto& shard : shards) {
    shard.store(0, std::memory_order_relaxed);
  }
}

}  // namespace duckdb
