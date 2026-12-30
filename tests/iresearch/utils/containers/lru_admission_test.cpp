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

#include <cstdint>
#include <memory>

#include "iresearch/utils/containers/lru_cache.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

struct MoveOnlyKey {
  explicit MoveOnlyKey(int32_t value) : value{value} {}
  MoveOnlyKey(MoveOnlyKey&&) = default;
  MoveOnlyKey(const MoveOnlyKey&) = delete;
  operator int32_t() const { return value; }

  int32_t value;
};

TEST(LruAdmissionTest, MoveOnlyKeysSurviveLookupsAndReplacement) {
  using Cache = duckdb::SharedLruCache<MoveOnlyKey, int32_t, int32_t>;
  Cache cache;
  auto put = [&](int32_t key, int32_t value) {
    auto entry =
      Cache::Prepare(MoveOnlyKey{key}, std::make_shared<int32_t>(value), 1);
    return cache.Put(entry);
  };
  EXPECT_EQ(put(1, 1), 0);
  EXPECT_EQ(put(2, 2), 0);
  const auto first = cache.Get(1);
  ASSERT_TRUE(first);
  EXPECT_EQ(*first, 1);
  EXPECT_EQ(put(3, 3), 0);
  Cache::Entries removed;
  EXPECT_EQ(cache.EvictOldest(1, removed), 1);
  EXPECT_FALSE(cache.Get(2));
  EXPECT_EQ(cache.Get(1), first);
  EXPECT_EQ(put(1, 4), 1);
  const auto replaced = cache.Get(1);
  ASSERT_TRUE(replaced);
  EXPECT_EQ(*replaced, 4);
  EXPECT_EQ(cache.Size(), 2);
}

TEST(LruAdmissionTest, RetainsAllEntriesUntilExplicitEviction) {
  using Cache = duckdb::SharedLruCache<int32_t, int32_t>;
  Cache cache;
  for (int32_t i = 0; i < 100; ++i) {
    auto entry = Cache::Prepare(i, std::make_shared<int32_t>(i), 100);
    ASSERT_EQ(cache.Put(entry), 0);
  }
  EXPECT_EQ(cache.Size(), 100);
  Cache::Entries removed;
  EXPECT_EQ(cache.EvictOldest(4000, removed), 4000);
  EXPECT_EQ(cache.Size(), 60);
  EXPECT_FALSE(cache.Get(39));
  EXPECT_TRUE(cache.Get(40));
}

}  // namespace
