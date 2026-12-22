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

#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/analysis/tokenizer_pool.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/storage/shared_object_cache.hpp>
#include <vector>

#include "app/embedded.h"

namespace sdb {
namespace {

using irs::analysis::TokenizerPool;

struct SharedTokenizerPoolTest : ::testing::Test {
  duckdb::DuckDB db = app::NewInstance();
  duckdb::SharedObjectCache& cache{db.instance->GetSharedObjectCache()};
  duckdb::ObjectCache& object_cache{db.instance->GetObjectCache()};
  duckdb::BufferPool& pool{
    duckdb::BufferManager::GetBufferManager(*db.instance).GetBufferPool()};
};

irs::analysis::BoundTokenizerOptions KeywordConfig() {
  return {{
    .config = irs::KeywordTokenizer::Options{},
    .input = duckdb::LogicalTypeId::VARCHAR,
    .term_type = duckdb::LogicalTypeId::VARCHAR,
  }};
}

std::shared_ptr<TokenizerPool> GetPool(duckdb::DatabaseInstance& db,
                                       std::string_view key) {
  return TokenizerPool::Get(db, key, KeywordConfig);
}

void Recycle(const std::shared_ptr<TokenizerPool>& pool) {
  TokenizerPool::Acquire(pool, nullptr).reset();
}

TEST_F(SharedTokenizerPoolTest, one_pool_per_key) {
  auto a = GetPool(*db.instance, "42");
  auto b = GetPool(*db.instance, "42");
  auto c = GetPool(*db.instance, "43");
  EXPECT_EQ(a.get(), b.get());
  EXPECT_NE(a.get(), c.get());
}

TEST_F(SharedTokenizerPoolTest, pool_binds_once_per_key) {
  size_t binds = 0;
  const auto bind = [&] {
    ++binds;
    return KeywordConfig();
  };
  auto a = TokenizerPool::Get(*db.instance, "42", bind);
  auto b = TokenizerPool::Get(*db.instance, "42", bind);
  EXPECT_EQ(1u, binds);
  EXPECT_EQ(&a->Config(), &b->Config());
}

TEST_F(SharedTokenizerPoolTest, pool_recycles_released_instances) {
  auto pool_a = GetPool(*db.instance, "42");
  EXPECT_EQ(0u, pool_a->IdleCount());
  auto first = TokenizerPool::Acquire(pool_a, nullptr);
  auto second = TokenizerPool::Acquire(pool_a, nullptr);
  auto* first_raw = first.get();
  auto* second_raw = second.get();
  first.reset();
  second.reset();
  EXPECT_EQ(2u, pool_a->IdleCount());
  const auto second_again = TokenizerPool::Acquire(pool_a, nullptr);
  const auto first_again = TokenizerPool::Acquire(pool_a, nullptr);
  EXPECT_EQ(second_raw, second_again.get());
  EXPECT_EQ(first_raw, first_again.get());
  EXPECT_EQ(0u, pool_a->IdleCount());
}

TEST_F(SharedTokenizerPoolTest, pool_caps_idle_instances) {
  const auto small =
    std::make_shared<TokenizerPool>(*db.instance, KeywordConfig(), 2);
  std::vector<TokenizerPool::Lease> leases;
  for (size_t i = 0; i < 3; ++i) {
    leases.push_back(TokenizerPool::Acquire(small, nullptr));
  }
  leases.clear();
  EXPECT_EQ(2u, small->IdleCount());
}

TEST_F(SharedTokenizerPoolTest, idle_instances_yield_to_memory_pressure) {
  auto pool_a = GetPool(*db.instance, "42");
  Recycle(pool_a);
  EXPECT_EQ(1u, pool_a->IdleCount());
  EXPECT_EQ(1u, object_cache.GetEntryCount());
  object_cache.EvictToReduceMemory(size_t{1} << 40);
  EXPECT_EQ(0u, pool_a->IdleCount());
  EXPECT_EQ(0u, object_cache.GetEntryCount());
  Recycle(pool_a);
  EXPECT_EQ(1u, pool_a->IdleCount());
  EXPECT_EQ(1u, object_cache.GetEntryCount());
}

TEST_F(SharedTokenizerPoolTest, idle_pool_outlives_holders_until_evicted) {
  const auto before = pool.GetUsedMemory();
  Recycle(GetPool(*db.instance, "42"));
  auto again = GetPool(*db.instance, "42");
  EXPECT_EQ(1u, again->IdleCount());
  again.reset();
  EXPECT_EQ(1u, cache.GetEntryCount());
  object_cache.EvictToReduceMemory(size_t{1} << 40);
  EXPECT_EQ(0u, cache.GetEntryCount());
  EXPECT_EQ(0u, object_cache.GetEntryCount());
  EXPECT_EQ(before, pool.GetUsedMemory());
}

TEST_F(SharedTokenizerPoolTest,
       pool_without_idle_instances_dies_with_last_holder) {
  const auto before = pool.GetUsedMemory();
  auto pool_a = GetPool(*db.instance, "42");
  auto pool_b = pool_a;
  pool_a.reset();
  pool_b.reset();
  EXPECT_EQ(0u, cache.GetEntryCount());
  EXPECT_EQ(0u, object_cache.GetEntryCount());
  EXPECT_EQ(before, pool.GetUsedMemory());
}

TEST(TokenizerPoolLifetimeTest, pool_outlives_database) {
  std::shared_ptr<TokenizerPool> survivor;
  TokenizerPool::Lease late;
  {
    duckdb::DuckDB db = app::NewInstance();
    survivor = GetPool(*db.instance, "42");
    late = TokenizerPool::Acquire(survivor, nullptr);
    Recycle(survivor);
    EXPECT_EQ(1u, survivor->IdleCount());
  }
  EXPECT_EQ(0u, survivor->IdleCount());
  late.reset();
  EXPECT_EQ(0u, survivor->IdleCount());
  survivor.reset();
}

}  // namespace
}  // namespace sdb
