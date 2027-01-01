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

#include <gtest/gtest.h>

#include <array>
#include <bitset>
#include <cstddef>
#include <cstdint>
#include <string>

#include "server/storage/keys/hot_keys.hpp"
#include "server/storage/writes.hpp"

namespace {

using sdb::search::HashedKey;
using sdb::search::ProposedKeys;

TEST(ProposedKeysTest, TheKeysOfAShardUseAllOfTheirTable) {
  constexpr size_t kSlots = 1024;
  constexpr size_t kTags = 128;
  constexpr size_t kKeysPerShard = 4096;
  std::array<std::bitset<kSlots>, ProposedKeys::kShards> slots;
  std::array<std::bitset<kTags>, ProposedKeys::kShards> tags;
  for (size_t i = 0; i < kKeysPerShard * ProposedKeys::kShards; ++i) {
    const auto text = std::to_string(i);
    const HashedKey key{duckdb::string_t{text}};
    const auto shard = ProposedKeys::ShardIndex(key);
    ASSERT_LT(shard, ProposedKeys::kShards);
    slots[shard].set(key.hash % kSlots);
    tags[shard].set(key.hash >> 57);
  }
  for (size_t shard = 0; shard < ProposedKeys::kShards; ++shard) {
    EXPECT_GT(slots[shard].count(), kSlots * 9 / 10) << shard;
    EXPECT_TRUE(tags[shard].all()) << shard;
  }
}

}  // namespace
