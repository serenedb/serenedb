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

#include <vector>

#include "iresearch/analysis/dict/stopword_set.hpp"
#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/analysis/tokenizers/ngram.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/io/cache/shared_object_cache.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "server/catalog/tokenizer/pool.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/token_sink_utils.hpp"

namespace {

using irs::analysis::StopwordSet;
using irs::analysis::TokenizerPool;

struct SharedResourcesTest : ::testing::Test {
  SharedResourcesTest() {
    object_cache.EvictToReduceMemory(size_t{1} << 40);
    others = tests::Cache().GetEntryCount();
    idle_others = object_cache.GetEntryCount(irs::Runtime::Get().Objects());
  }

  size_t Pools() const { return tests::Cache().GetEntryCount() - others; }
  size_t IdlePools() const {
    return object_cache.GetEntryCount(irs::Runtime::Get().Objects()) -
           idle_others;
  }

  duckdb::SharedObjectCache cache;
  duckdb::GlobalObjectCache& object_cache{duckdb::GlobalObjectCache::Get()};
  duckdb::BufferPool& pool{duckdb::BufferPool::Get()};
  size_t others = 0;
  size_t idle_others = 0;

  std::shared_ptr<const StopwordSet> Stopwords(std::vector<std::string> words) {
    return StopwordSet::GetOrBuild(
      cache, std::make_unique<StopwordSet>(std::move(words)));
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
  const auto before = pool.GetTagMemory(duckdb::MemoryTag::OBJECT_CACHE);
  auto a = Stopwords({"aaaaaaaaaa", "bbbbbbbbbb"});
  const auto bytes = a->GetEstimatedCacheMemory();
  ASSERT_GT(bytes, 0u);
  EXPECT_EQ(before + bytes, pool.GetTagMemory(duckdb::MemoryTag::OBJECT_CACHE));
  EXPECT_EQ(bytes, cache.GetMemoryUsage());
  auto b = a;
  a.reset();
  EXPECT_EQ(before + bytes, pool.GetTagMemory(duckdb::MemoryTag::OBJECT_CACHE));
  b.reset();
  EXPECT_EQ(before, pool.GetTagMemory(duckdb::MemoryTag::OBJECT_CACHE));
  EXPECT_EQ(0u, cache.GetEntryCount());
  EXPECT_EQ(0u, cache.GetMemoryUsage());
}

irs::analysis::BoundTokenizerOptions KeywordConfig() {
  return {{
    .config = irs::KeywordTokenizer::Options{},
    .input = duckdb::LogicalTypeId::VARCHAR,
    .term_type = duckdb::LogicalTypeId::VARCHAR,
  }};
}

std::shared_ptr<TokenizerPool> GetPool(std::string_view key) {
  return TokenizerPool::Get(key, KeywordConfig);
}

void Recycle(const std::shared_ptr<TokenizerPool>& pool) {
  TokenizerPool::Acquire(pool, nullptr).reset();
}

TEST_F(SharedResourcesTest, one_pool_per_key) {
  auto a = GetPool("42");
  auto b = GetPool("42");
  auto c = GetPool("43");
  EXPECT_EQ(a.get(), b.get());
  EXPECT_NE(a.get(), c.get());
}

TEST_F(SharedResourcesTest, pool_binds_once_per_key) {
  size_t binds = 0;
  const auto bind = [&] {
    ++binds;
    return KeywordConfig();
  };
  auto a = TokenizerPool::Get("42", bind);
  auto b = TokenizerPool::Get("42", bind);
  EXPECT_EQ(1u, binds);
  EXPECT_EQ(&a->Config(), &b->Config());
}

TEST_F(SharedResourcesTest, pool_recycles_released_instances) {
  auto pool_a = GetPool("42");
  EXPECT_EQ(0u, pool_a->IdleCount());
  auto first = TokenizerPool::Acquire(pool_a, nullptr);
  auto second = TokenizerPool::Acquire(pool_a, nullptr);
  auto* first_raw = first.get();
  auto* second_raw = second.get();
  first.reset();
  second.reset();
  EXPECT_EQ(2u, pool_a->IdleCount());
  EXPECT_EQ(1u, IdlePools());
  const auto second_again = TokenizerPool::Acquire(pool_a, nullptr);
  const auto first_again = TokenizerPool::Acquire(pool_a, nullptr);
  EXPECT_EQ(second_raw, second_again.get());
  EXPECT_EQ(first_raw, first_again.get());
  EXPECT_EQ(0u, pool_a->IdleCount());
}

TEST_F(SharedResourcesTest, idle_tokenizer_charges_its_scratch_once) {
  using NGram = irs::analysis::NGramTokenizer;
  const auto grams = TokenizerPool::Get("grams", [] {
    return irs::analysis::BoundTokenizerOptions{{
      .config = NGram::Options{3, 3, false, NGram::InputType::UTF8},
      .input = duckdb::LogicalTypeId::VARCHAR,
      .term_type = duckdb::LogicalTypeId::VARCHAR,
    }};
  });
  const auto before = pool.GetTagMemory(duckdb::MemoryTag::OBJECT_CACHE);
  auto lease = TokenizerPool::Acquire(grams, nullptr);
  const auto allocated = pool.GetTagMemory(duckdb::MemoryTag::ALLOCATOR);
  ASSERT_TRUE(tests::Analyze(*lease, std::string(8192, 'x') + "é"));
  const auto bytes = lease->MemoryUsage();
  ASSERT_GT(bytes, 8192u);
  lease.reset();
  ASSERT_EQ(1u, grams->IdleCount());
  EXPECT_EQ(before, pool.GetTagMemory(duckdb::MemoryTag::OBJECT_CACHE));
  EXPECT_GE(pool.GetTagMemory(duckdb::MemoryTag::ALLOCATOR), allocated + bytes);
  object_cache.EvictToReduceMemory(bytes);
  EXPECT_EQ(0u, grams->IdleCount());
}

TEST_F(SharedResourcesTest, pool_caps_idle_instances) {
  const auto small = std::make_shared<TokenizerPool>(KeywordConfig(), 2);
  std::vector<TokenizerPool::Lease> leases;
  for (size_t i = 0; i < 3; ++i) {
    leases.push_back(TokenizerPool::Acquire(small, nullptr));
  }
  leases.clear();
  EXPECT_EQ(2u, small->IdleCount());
}

TEST_F(SharedResourcesTest, idle_instances_yield_to_memory_pressure) {
  auto pool_a = GetPool("42");
  Recycle(pool_a);
  EXPECT_EQ(1u, pool_a->IdleCount());
  EXPECT_EQ(1u, IdlePools());
  object_cache.EvictToReduceMemory(size_t{1} << 40);
  EXPECT_EQ(0u, pool_a->IdleCount());
  EXPECT_EQ(0u, IdlePools());
  Recycle(pool_a);
  EXPECT_EQ(1u, pool_a->IdleCount());
  EXPECT_EQ(1u, IdlePools());
}

TEST_F(SharedResourcesTest, idle_pool_outlives_holders_until_evicted) {
  const auto before = pool.GetUsedMemory();
  Recycle(GetPool("42"));
  auto again = GetPool("42");
  EXPECT_EQ(1u, again->IdleCount());
  again.reset();
  EXPECT_EQ(1u, Pools());
  object_cache.EvictToReduceMemory(size_t{1} << 40);
  EXPECT_EQ(0u, Pools());
  EXPECT_EQ(0u, IdlePools());
  EXPECT_EQ(before, pool.GetUsedMemory());
}

TEST_F(SharedResourcesTest, pool_without_idle_instances_dies_with_last_holder) {
  const auto before = pool.GetUsedMemory();
  auto pool_a = GetPool("42");
  auto pool_b = pool_a;
  pool_a.reset();
  pool_b.reset();
  EXPECT_EQ(0u, Pools());
  EXPECT_EQ(0u, IdlePools());
  EXPECT_EQ(before, pool.GetUsedMemory());
}

}  // namespace
