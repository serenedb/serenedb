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

#include <array>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

//! A counter that spreads concurrent updates across estimated CPU groups.
class ShardedCounter {
 public:
  void Add(idx_t count);
  //! The total is exact once all writers have stopped.
  idx_t GetTotal() const;
  //! Requires all writers to have stopped.
  void Reset();

 private:
  static constexpr idx_t SHARD_COUNT = 16;
  static constexpr idx_t CPUS_PER_SHARD = 16;

  std::array<PaddedAtomic<idx_t>, SHARD_COUNT> shards{};
};

}  // namespace duckdb
