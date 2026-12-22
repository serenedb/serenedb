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

#include "iresearch/analysis/stopword_set.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/cache/shared_object_cache.hpp"
#include <vector>

#include "tests/iresearch/host.hpp"

namespace {

using irs::analysis::StopwordSet;

struct StopwordSetTest : ::testing::Test {
  tests::Host host;
  duckdb::SharedObjectCache& cache{host.SharedObjects()};
  duckdb::BufferPool& pool{host.Pool()};

  std::shared_ptr<const StopwordSet> Stopwords(std::vector<std::string> words) {
    return StopwordSet::GetOrBuild(
      cache, std::make_unique<StopwordSet>(std::move(words)));
  }
};

TEST_F(StopwordSetTest, stopwords_intern_by_content) {
  const auto a = Stopwords({"a", "b", "c"});
  const auto b = Stopwords({"c", "a", "b"});
  const auto c = Stopwords({"a", "b"});
  EXPECT_EQ(a.get(), b.get());
  EXPECT_NE(a.get(), c.get());
  EXPECT_EQ(2u, cache.GetEntryCount());
}

TEST_F(StopwordSetTest, stopwords_digest_distinguishes_word_boundaries) {
  const auto a = Stopwords({"ab", "c"});
  const auto b = Stopwords({"a", "bc"});
  EXPECT_NE(a.get(), b.get());
  EXPECT_TRUE(a->Contains(std::string_view{"ab"}));
  EXPECT_FALSE(a->Contains(std::string_view{"a"}));
  EXPECT_TRUE(b->Contains(std::string_view{"bc"}));
  EXPECT_FALSE(b->Contains(std::string_view{"c"}));
}

TEST_F(StopwordSetTest, resource_dies_with_last_user_and_is_accounted) {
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

}  // namespace
