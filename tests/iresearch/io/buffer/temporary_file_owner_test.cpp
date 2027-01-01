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
#include <cstdint>
#include <limits>
#include <string>
#include <thread>

#include "iresearch/io/buffer/block_allocator.hpp"
#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/temporary_file_manager.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace duckdb {
namespace {

TEST(TemporaryFileOwnerTest, EveryPrefixIdentifiesOnlyOneInstance) {
  const std::string name = "sdb_temp_";
  irs::containers::FlatHashSet<std::string> prefixes;
  for (int64_t pid = 1; pid < 64; ++pid) {
    for (idx_t instance = 0; instance < 64; ++instance) {
      const TemporaryFileOwner written{pid, instance};
      auto prefix = TemporaryFilePrefix(name, written);
      ASSERT_TRUE(prefixes.insert(prefix).second);
      for (const auto& file :
           {prefix + "storage_DEFAULT-0.tmp", prefix + "block-7.block",
            TemporaryOwnerMarkerName(name, written)}) {
        TemporaryFileOwner parsed;
        ASSERT_TRUE(TryParseTemporaryFileOwner(name, file, parsed)) << file;
        ASSERT_EQ(parsed, written);
      }
    }
  }
  EXPECT_EQ(prefixes.size(), 63 * 64);
}

TEST(TemporaryFileOwnerTest, IgnoreOtherVersionsAndPrefixes) {
  EXPECT_EQ(TemporaryFilePrefix("sdb_temp_", {7, 3}), "sdb_temp_7_3_");
  for (const auto* file :
       {"sdb_temp_5ee2fed7-f0e1-4e7f-9399-d813d74cee53_storage_DEFAULT-0.tmp",
        "sdb_temp_storage_DEFAULT-0.tmp", "sdb_temp_block-1.block",
        "sdb_temp_-1_0_storage_DEFAULT-0.tmp",
        "sdb_temp_1_ _storage_DEFAULT-0.tmp",
        "duckdb_temp_7_3_storage_DEFAULT-0.tmp", "something_else.tmp"}) {
    TemporaryFileOwner parsed;
    EXPECT_FALSE(TryParseTemporaryFileOwner("sdb_temp_", file, parsed)) << file;
  }
}

class BlockAllocatorTest : public TestBase {};

TEST_F(BlockAllocatorTest,
       BlocksSurviveTheirAllocatingThreadAndCountOnceOnFree) {
  auto& allocator = BlockAllocator::Get();
  std::array<data_ptr_t, 16> blocks{};
  std::thread producer{[&] {
    for (size_t i = 0; i < blocks.size(); ++i) {
      blocks[i] = allocator.AllocateData(DEFAULT_BLOCK_ALLOC_SIZE);
      blocks[i][0] = static_cast<uint8_t>(i);
    }
  }};
  producer.join();
  const auto before = allocator.GetDeallocatedSinceFlush();
  std::thread consumer{[&] {
    for (size_t i = 0; i < blocks.size(); ++i) {
      EXPECT_EQ(blocks[i][0], i);
      allocator.FreeData(blocks[i], DEFAULT_BLOCK_ALLOC_SIZE);
    }
  }};
  consumer.join();
  const auto freed = allocator.GetDeallocatedSinceFlush();
  EXPECT_GE(freed, before + blocks.size() * DEFAULT_BLOCK_ALLOC_SIZE);
  EXPECT_EQ(allocator.ClaimDeallocated(std::numeric_limits<idx_t>::max()), 0);
  EXPECT_GE(allocator.GetDeallocatedSinceFlush(), freed);
  if (allocator.SupportsFlush()) {
    const auto claimed = allocator.ClaimDeallocated(DEFAULT_BLOCK_ALLOC_SIZE);
    EXPECT_GE(claimed, freed);
    allocator.FlushAll(claimed);
    EXPECT_LT(allocator.GetDeallocatedSinceFlush(), freed);
  }
}

}  // namespace
}  // namespace duckdb
