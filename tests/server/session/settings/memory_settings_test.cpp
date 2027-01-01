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

#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/session_memory.hpp"
#include "server/session/connection.hpp"

namespace sdb {
namespace {

using duckdb::BufferPool;

constexpr uint64_t kMiB = uint64_t{1} << 20;

TEST(MemorySettingsTest, AllocatorSettingsChangeThePool) {
  auto& pool = BufferPool::Get();
  const auto threshold = pool.GetAllocatorBulkDeallocationFlushThreshold();
  const auto cache_min = pool.GetExternalFileCacheMinMemory();
  duckdb::Connection live;
  ASSERT_FALSE(
    live
      .Query("SET GLOBAL allocator_bulk_deallocation_flush_threshold = '1MiB'")
      ->HasError());
  ASSERT_FALSE(live.Query("SET GLOBAL external_file_cache_min_memory = '2MiB'")
                 ->HasError());
  EXPECT_EQ(kMiB, pool.GetAllocatorBulkDeallocationFlushThreshold());
  EXPECT_EQ(2 * kMiB, pool.GetExternalFileCacheMinMemory());
  ASSERT_FALSE(
    live.Query("RESET GLOBAL allocator_bulk_deallocation_flush_threshold")
      ->HasError());
  ASSERT_FALSE(
    live.Query("RESET GLOBAL external_file_cache_min_memory")->HasError());
  EXPECT_EQ(threshold, pool.GetAllocatorBulkDeallocationFlushThreshold());
  EXPECT_EQ(cache_min, pool.GetExternalFileCacheMinMemory());
}

TEST(MemorySettingsTest, SessionLimitsReachTheMemoryOfTheirSession) {
  duckdb::Connection con;
  duckdb::Connection other;
  con.Query("SET memory_limit = '64MiB'")->ThrowIfError();
  con.Query("SET operator_memory_limit = '8MiB'")->ThrowIfError();
  auto& buffers = duckdb::BufferManager::GetBufferManager(*con.context);
  EXPECT_EQ(64 * kMiB, buffers.GetMaxMemory());
  EXPECT_EQ(8 * kMiB, buffers.GetOperatorMemoryLimit());
  EXPECT_EQ(
    BufferPool::Get().GetMaxMemory(),
    duckdb::BufferManager::GetBufferManager(*other.context).GetMaxMemory());
}

}  // namespace
}  // namespace sdb
