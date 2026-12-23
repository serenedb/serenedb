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

#include <absl/hash/hash.h>
#include <absl/strings/str_cat.h>

#include <cstddef>
#include <cstdint>
#include <iresearch/common/enums/memory_tag.hpp>
#include <iresearch/common/lru_cache.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/buffer/buffer_pool_reservation.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <memory>
#include <string>
#include <utility>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

struct TestValue {
  int32_t value;
  duckdb::idx_t size = 100;
};

struct MoveOnlyKey {
  explicit MoveOnlyKey(int32_t value) : value{value} {}
  MoveOnlyKey(MoveOnlyKey&&) noexcept = default;
  MoveOnlyKey& operator=(MoveOnlyKey&&) noexcept = default;
  MoveOnlyKey(const MoveOnlyKey&) = delete;
  MoveOnlyKey& operator=(const MoveOnlyKey&) = delete;

  int32_t value;
};

struct MoveOnlyKeyHash {
  size_t operator()(const MoveOnlyKey& key) const {
    return absl::HashOf(key.value);
  }
};

struct MoveOnlyKeyEqual {
  bool operator()(const MoveOnlyKey& lhs, const MoveOnlyKey& rhs) const {
    return lhs.value == rhs.value;
  }
};

using WeightedCache =
  duckdb::SharedLruCache<std::string, TestValue, duckdb::BufferPoolPayload>;

class SharedLruCacheTest : public ::testing::Test {
 protected:
  void Put(WeightedCache& cache, std::string key,
           const std::shared_ptr<TestValue>& value) {
    auto reservation = std::make_unique<duckdb::TempBufferPoolReservation>(
      duckdb::MemoryTag::OBJECT_CACHE, _pool, value->size);
    cache.Put(std::move(key), value, std::move(reservation));
  }

 private:
  // Each test needs a live buffer pool until the last cache entry is released.
  duckdb::DuckDB _db = tests::NewInstance();
  duckdb::BufferPool& _pool = _db.instance->GetBufferPool();
};

}  // namespace

TEST_F(SharedLruCacheTest, PutAndGet) {
  WeightedCache cache{1000};
  const auto value = std::make_shared<TestValue>(42, 100);
  Put(cache, "key1", value);

  const auto result = cache.Get("key1");
  ASSERT_TRUE(result);
  EXPECT_EQ(result->value, 42);
  EXPECT_EQ(cache.Size(), 1);
  EXPECT_EQ(cache.CurrentTotalWeight(), 100);
}

TEST_F(SharedLruCacheTest, MissingKey) {
  WeightedCache cache{1000};
  EXPECT_FALSE(cache.Get("nonexistent"));
}

TEST_F(SharedLruCacheTest, ReplacementUpdatesWeight) {
  WeightedCache cache{1000};
  const auto first = std::make_shared<TestValue>(1, 100);
  const auto second = std::make_shared<TestValue>(2, 150);
  Put(cache, "key1", first);
  Put(cache, "key1", second);

  const auto result = cache.Get("key1");
  ASSERT_TRUE(result);
  EXPECT_EQ(result->value, 2);
  EXPECT_EQ(cache.CurrentTotalWeight(), 150);
}

TEST_F(SharedLruCacheTest, DeleteReleasesWeightOnce) {
  WeightedCache cache{1000};
  const auto value = std::make_shared<TestValue>(42, 100);
  Put(cache, "key1", value);

  EXPECT_TRUE(cache.Delete("key1"));
  EXPECT_FALSE(cache.Get("key1"));
  EXPECT_EQ(cache.Size(), 0);
  EXPECT_EQ(cache.CurrentTotalWeight(), 0);
  EXPECT_FALSE(cache.Delete("key1"));
}

TEST_F(SharedLruCacheTest, EvictsLeastRecentlyUsedWhenOverweight) {
  WeightedCache cache{500};
  const auto first = std::make_shared<TestValue>(1, 200);
  const auto second = std::make_shared<TestValue>(2, 200);
  const auto third = std::make_shared<TestValue>(3, 200);
  Put(cache, "key1", first);
  Put(cache, "key2", second);
  Put(cache, "key3", third);

  EXPECT_FALSE(cache.Get("key1"));
  EXPECT_TRUE(cache.Get("key2"));
  EXPECT_TRUE(cache.Get("key3"));
  EXPECT_EQ(cache.Size(), 2);
  EXPECT_LE(cache.CurrentTotalWeight(), 500);
}

TEST_F(SharedLruCacheTest, GetRefreshesEvictionOrder) {
  WeightedCache cache{300};
  const auto first = std::make_shared<TestValue>(1, 100);
  const auto second = std::make_shared<TestValue>(2, 100);
  const auto third = std::make_shared<TestValue>(3, 100);
  const auto fourth = std::make_shared<TestValue>(4, 100);
  Put(cache, "key1", first);
  Put(cache, "key2", second);
  Put(cache, "key3", third);
  ASSERT_TRUE(cache.Get("key1"));
  Put(cache, "key4", fourth);

  EXPECT_TRUE(cache.Get("key1"));
  EXPECT_FALSE(cache.Get("key2"));
  EXPECT_TRUE(cache.Get("key3"));
  EXPECT_TRUE(cache.Get("key4"));
}

TEST(MoveOnlyLruCacheTest, LookupEvictionAndReplacement) {
  duckdb::SharedLruCache<MoveOnlyKey, TestValue, duckdb::DefaultPayload,
                         MoveOnlyKeyHash, MoveOnlyKeyEqual>
    cache{2};
  const auto first = std::make_shared<TestValue>(1);
  const auto second = std::make_shared<TestValue>(2);
  const auto third = std::make_shared<TestValue>(3);
  const auto fourth = std::make_shared<TestValue>(4);
  cache.Put(MoveOnlyKey{1}, first);
  cache.Put(MoveOnlyKey{2}, second);

  const MoveOnlyKey key1{1};
  const auto check_first = [&](int32_t expected) {
    const auto result = cache.Get(key1);
    ASSERT_TRUE(result);
    EXPECT_EQ(result->value, expected);
  };
  check_first(1);

  cache.Put(MoveOnlyKey{3}, third);
  const MoveOnlyKey key2{2};
  EXPECT_FALSE(cache.Get(key2));
  check_first(1);

  cache.Put(MoveOnlyKey{1}, fourth);
  check_first(4);
  EXPECT_EQ(cache.Size(), 2);
}

TEST_F(SharedLruCacheTest, ZeroCapacityMeansUnlimited) {
  WeightedCache cache{0};
  for (int32_t i = 0; i < 100; ++i) {
    Put(cache, absl::StrCat("key", i), std::make_shared<TestValue>(i, 100));
  }
  EXPECT_EQ(cache.Size(), 100);
}

TEST_F(SharedLruCacheTest, ClearResetsWeightAndEntries) {
  WeightedCache cache{1000};
  const auto first = std::make_shared<TestValue>(1, 100);
  const auto second = std::make_shared<TestValue>(2, 100);
  Put(cache, "key1", first);
  Put(cache, "key2", second);

  cache.Clear();
  EXPECT_EQ(cache.Size(), 0);
  EXPECT_EQ(cache.CurrentTotalWeight(), 0);
  EXPECT_FALSE(cache.Get("key1"));
  EXPECT_FALSE(cache.Get("key2"));
}

TEST_F(SharedLruCacheTest, EvictsEnoughWeightStartingWithOldestEntries) {
  WeightedCache cache{20000};
  constexpr duckdb::idx_t kObjectSize = 1000;
  for (int32_t i = 0; i < 10; ++i) {
    Put(cache, absl::StrCat("key", i),
        std::make_shared<TestValue>(i, kObjectSize));
  }
  ASSERT_EQ(cache.Size(), 10);
  ASSERT_EQ(cache.CurrentTotalWeight(), 10 * kObjectSize);

  constexpr auto kBytesToFree = 4 * kObjectSize;
  const auto freed = cache.EvictToReduceAtLeast(kBytesToFree);
  EXPECT_GE(freed, kBytesToFree);
  EXPECT_EQ(cache.CurrentTotalWeight(), 6 * kObjectSize);
  EXPECT_EQ(cache.Size(), 6);
  for (int32_t i = 0; i < 4; ++i) {
    EXPECT_FALSE(cache.Get(absl::StrCat("key", i))) << i;
  }
  // Evicting four entries leaves all six keys starting at key4.
  for (int32_t i = 4; i < 10; ++i) {
    EXPECT_TRUE(cache.Get(absl::StrCat("key", i))) << i;
  }
}
