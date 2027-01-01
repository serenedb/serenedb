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

#include <absl/strings/str_cat.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/containers/lru_cache.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using Cache = duckdb::SharedLruCache<std::string, int32_t, std::string_view>;

class SharedLruCacheTest : public ::testing::Test {
 protected:
  static Cache::Entries Prepare(std::string key, int32_t value,
                                duckdb::idx_t weight = 100) {
    return Cache::Prepare(std::move(key), std::make_shared<int32_t>(value),
                          weight);
  }

  void Put(std::string key, int32_t value) {
    auto pending = Prepare(std::move(key), value);
    ASSERT_EQ(_cache.Put(pending), 0);
    ASSERT_TRUE(pending.empty());
  }

  void Check(std::string_view key, int32_t expected) {
    const auto value = _cache.Get(key);
    ASSERT_TRUE(value) << key;
    EXPECT_EQ(*value, expected) << key;
  }

  Cache _cache;
  Cache::Entries _removed;
};

}  // namespace

TEST_F(SharedLruCacheTest, PutAndGet) {
  Put("key1", 42);
  Check("key1", 42);
  EXPECT_EQ(_cache.Size(), 1);
}

TEST_F(SharedLruCacheTest, MissingKey) {
  EXPECT_FALSE(_cache.Get("nonexistent"));
}

TEST_F(SharedLruCacheTest, ReplacementHandsBackTheOldValueAndWeight) {
  Put("key1", 1);
  auto pending = Prepare("key1", 2, 150);
  EXPECT_EQ(_cache.Put(pending), 100);
  ASSERT_EQ(pending.size(), 1);
  EXPECT_EQ(*pending.front().value, 1);

  Check("key1", 2);
  EXPECT_EQ(_cache.Size(), 1);
  EXPECT_EQ(_cache.Delete("key1", _removed), 150);
}

TEST_F(SharedLruCacheTest, DeleteReleasesWeightOnce) {
  Put("key1", 42);
  EXPECT_EQ(_cache.Delete("key1", _removed), 100);
  EXPECT_FALSE(_cache.Get("key1"));
  EXPECT_EQ(_cache.Size(), 0);
  EXPECT_EQ(_cache.Delete("key1", _removed), 0);
  EXPECT_EQ(_removed.size(), 1);
}

TEST_F(SharedLruCacheTest, GetRefreshesEvictionOrder) {
  Put("key1", 1);
  Put("key2", 2);
  Put("key3", 3);
  Check("key1", 1);

  EXPECT_EQ(_cache.EvictOldest(1, _removed), 100);
  EXPECT_FALSE(_cache.Get("key2"));
  Check("key1", 1);
  Check("key3", 3);
}

TEST_F(SharedLruCacheTest, ReplacementRefreshesEvictionOrder) {
  Put("key1", 1);
  Put("key2", 2);
  auto pending = Prepare("key1", 3);
  EXPECT_EQ(_cache.Put(pending), 100);

  EXPECT_EQ(_cache.EvictOldest(1, _removed), 100);
  EXPECT_FALSE(_cache.Get("key2"));
  Check("key1", 3);
}

TEST_F(SharedLruCacheTest, EvictsEnoughWeightStartingWithOldestEntries) {
  for (int32_t i = 0; i < 10; ++i) {
    Put(absl::StrCat("key", i), i);
  }
  EXPECT_EQ(_cache.EvictOldest(350, _removed), 400);
  EXPECT_EQ(_removed.size(), 4);
  EXPECT_EQ(_cache.Size(), 6);
  for (int32_t i = 0; i < 4; ++i) {
    EXPECT_FALSE(_cache.Get(absl::StrCat("key", i))) << i;
  }
  for (int32_t i = 4; i < 10; ++i) {
    Check(absl::StrCat("key", i), i);
  }
}

TEST_F(SharedLruCacheTest, EvictionKeepsTheMostRecentEntries) {
  Put("key1", 1);
  Put("key2", 2);
  Put("key3", 3);
  EXPECT_EQ(_cache.EvictOldest(1000, _removed, 2), 100);
  EXPECT_FALSE(_cache.Get("key1"));
  EXPECT_EQ(_cache.Size(), 2);
}

TEST_F(SharedLruCacheTest, ReadEntriesDoNotPushOutTheNewestOne) {
  Put("key1", 1);
  Put("key2", 2);
  Check("key1", 1);
  Check("key2", 2);
  Put("key3", 3);
  EXPECT_EQ(_cache.EvictOldest(1, _removed, 1), 100);
  EXPECT_FALSE(_cache.Get("key1"));
  Check("key2", 2);
  Check("key3", 3);
}

TEST_F(SharedLruCacheTest, EvictionCanSpareValuesInUse) {
  Put("key1", 1);
  const auto used = _cache.Get("key1");
  Put("key2", 2);
  Put("key3", 3);
  EXPECT_EQ(_cache.EvictOldest(1000, _removed, 0, true), 200);
  EXPECT_EQ(_cache.Size(), 1);
  Check("key1", 1);
  EXPECT_EQ(_cache.EvictOldest(1000, _removed), 100);
  EXPECT_EQ(_cache.Size(), 0);
}

TEST_F(SharedLruCacheTest, EvictionCanSpareWhatNewerReadersRead) {
  Put("read by nobody", 0);
  for (const int32_t reader : {1, 2, 3}) {
    auto pending =
      Cache::Prepare(absl::StrCat("put by ", reader),
                     std::make_shared<int32_t>(reader), 100, reader);
    ASSERT_EQ(_cache.Put(pending), 0);
  }
  _cache.Get("put by 1", 3);
  _cache.Get("put by 3", 1);
  EXPECT_EQ(_cache.EvictOldest(1000, _removed, 0, true, 2), 100);
  EXPECT_FALSE(_cache.Get("put by 2"));
  Check("read by nobody", 0);
  Check("put by 1", 1);
  Check("put by 3", 3);
  EXPECT_EQ(_cache.EvictOldest(1000, _removed, 0, true, 3), 200);
  Check("read by nobody", 0);
  EXPECT_EQ(_cache.EvictOldest(1000, _removed, 0, true), 100);
  EXPECT_EQ(_cache.Size(), 0);
}

TEST_F(SharedLruCacheTest, ClearHandsBackAllEntries) {
  Put("key1", 1);
  Put("key2", 2);
  _cache.Clear(_removed);
  EXPECT_EQ(_removed.size(), 2);
  EXPECT_EQ(_cache.Size(), 0);
  EXPECT_FALSE(_cache.Get("key1"));
  EXPECT_FALSE(_cache.Get("key2"));
}
