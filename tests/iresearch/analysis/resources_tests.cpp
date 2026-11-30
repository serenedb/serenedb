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

#include <duckdb.hpp>
#include <duckdb/storage/buffer/buffer_pool.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <duckdb/storage/object_cache.hpp>
#include <duckdb/storage/shared_object_cache.hpp>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/analysis/stopword_set.hpp>
#include <iresearch/analysis/tokenizer_pool.hpp>
#include <vector>

namespace {

using irs::analysis::StopwordSet;
using irs::analysis::TokenizerPool;
using irs::analysis::TokenizerPoolRef;

struct SharedResourcesTest : ::testing::Test {
  duckdb::DuckDB db{nullptr};
  duckdb::SharedObjectCache& cache{db.instance->GetSharedObjectCache()};
  duckdb::ObjectCache& object_cache{db.instance->GetObjectCache()};
  duckdb::BufferPool& pool{
    duckdb::BufferManager::GetBufferManager(*db.instance).GetBufferPool()};

  duckdb::shared_ptr<const StopwordSet> Stopwords(
    std::vector<std::string> words) {
    return StopwordSet::GetOrBuild(
      cache, duckdb::make_uniq<StopwordSet>(std::move(words)));
  }
};

TEST_F(SharedResourcesTest, stopwords_intern_by_content) {
  const auto a = Stopwords({"a", "b", "c"});
  const auto b = Stopwords({"c", "a", "b"});
  const auto c = Stopwords({"a", "b"});
  EXPECT_EQ(a.get(), b.get());
  EXPECT_NE(a.get(), c.get());
  EXPECT_EQ(2u, cache.GetEntryCount());
}

TEST_F(SharedResourcesTest, stopwords_digest_distinguishes_word_boundaries) {
  const auto a = Stopwords({"ab", "c"});
  const auto b = Stopwords({"a", "bc"});
  EXPECT_NE(a.get(), b.get());
  EXPECT_TRUE(a->Contains(std::string_view{"ab"}));
  EXPECT_FALSE(a->Contains(std::string_view{"a"}));
  EXPECT_TRUE(b->Contains(std::string_view{"bc"}));
  EXPECT_FALSE(b->Contains(std::string_view{"c"}));
}

TEST_F(SharedResourcesTest, resource_dies_with_last_user_and_is_accounted) {
  const auto before = pool.GetUsedMemory();
  auto a = Stopwords({"aaaaaaaaaa", "bbbbbbbbbb"});
  const auto bytes = a->GetEstimatedCacheMemory().GetIndex();
  ASSERT_GT(bytes, 0u);
  EXPECT_EQ(before + bytes, pool.GetUsedMemory());
  EXPECT_EQ(bytes, cache.GetMemoryUsage());
  auto b = a;
  a.reset();
  EXPECT_EQ(before + bytes, pool.GetUsedMemory());
  b.reset();
  EXPECT_EQ(before, pool.GetUsedMemory());
  EXPECT_EQ(0u, cache.GetEntryCount());
  EXPECT_EQ(0u, cache.GetMemoryUsage());
}

irs::analysis::BoundTokenizerOptions KeywordConfig() {
  return {
    .config = irs::KeywordTokenizer::Options{},
    .input = duckdb::LogicalTypeId::VARCHAR,
    .term_type = duckdb::LogicalTypeId::VARCHAR,
  };
}

TokenizerPoolRef GetPool(duckdb::DatabaseInstance& db, std::string_view key) {
  return TokenizerPool::Get(db, key, KeywordConfig);
}

void Recycle(const TokenizerPoolRef& pool) {
  TokenizerPool::Acquire(pool, nullptr).reset();
}

TEST_F(SharedResourcesTest, one_pool_per_key) {
  auto a = GetPool(*db.instance, "42");
  auto b = GetPool(*db.instance, "42");
  auto c = GetPool(*db.instance, "43");
  EXPECT_EQ(a.get(), b.get());
  EXPECT_NE(a.get(), c.get());
}

TEST_F(SharedResourcesTest, pool_binds_once_per_key) {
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

TEST_F(SharedResourcesTest, pool_recycles_released_instances) {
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

TEST_F(SharedResourcesTest, pool_caps_idle_instances) {
  const auto small = duckdb::make_shared_ptr<TokenizerPool>(
    *db.instance, KeywordConfig(), false, 2);
  std::vector<TokenizerPool::Lease> leases;
  for (size_t i = 0; i < 3; ++i) {
    leases.push_back(TokenizerPool::Acquire(small, nullptr));
  }
  leases.clear();
  EXPECT_EQ(2u, small->IdleCount());
}

TEST_F(SharedResourcesTest, idle_instances_yield_to_memory_pressure) {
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

TEST_F(SharedResourcesTest, idle_pool_outlives_holders_until_evicted) {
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

TEST_F(SharedResourcesTest, owned_pool_dies_with_its_holder) {
  const auto before = pool.GetUsedMemory();
  auto own =
    duckdb::make_shared_ptr<TokenizerPool>(*db.instance, KeywordConfig());
  auto other =
    duckdb::make_shared_ptr<TokenizerPool>(*db.instance, KeywordConfig());
  Recycle(own);
  Recycle(other);
  EXPECT_EQ(2u, object_cache.GetEntryCount());
  EXPECT_EQ(0u, cache.GetEntryCount());
  own.reset();
  EXPECT_EQ(1u, object_cache.GetEntryCount());
  EXPECT_EQ(1u, other->IdleCount());
  other.reset();
  EXPECT_EQ(0u, object_cache.GetEntryCount());
  EXPECT_EQ(before, pool.GetUsedMemory());
}

TEST_F(SharedResourcesTest,
       owned_pool_idle_instances_yield_to_memory_pressure) {
  const auto own =
    duckdb::make_shared_ptr<TokenizerPool>(*db.instance, KeywordConfig());
  Recycle(own);
  EXPECT_EQ(1u, own->IdleCount());
  object_cache.EvictToReduceMemory(size_t{1} << 40);
  EXPECT_EQ(0u, own->IdleCount());
  EXPECT_EQ(0u, object_cache.GetEntryCount());
  Recycle(own);
  EXPECT_EQ(1u, own->IdleCount());
  EXPECT_EQ(1u, object_cache.GetEntryCount());
}

TEST_F(SharedResourcesTest, pool_without_idle_instances_dies_with_last_holder) {
  const auto before = pool.GetUsedMemory();
  auto pool_a = GetPool(*db.instance, "42");
  auto pool_b = pool_a;
  pool_a.reset();
  pool_b.reset();
  EXPECT_EQ(0u, cache.GetEntryCount());
  EXPECT_EQ(0u, object_cache.GetEntryCount());
  EXPECT_EQ(before, pool.GetUsedMemory());
}

TEST(tokenizer_pool_test, pool_outlives_database) {
  TokenizerPoolRef survivor;
  TokenizerPool::Lease late;
  {
    duckdb::DuckDB db{nullptr};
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
