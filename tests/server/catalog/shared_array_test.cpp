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

#include <cstdint>
#include <map>
#include <memory>
#include <random>
#include <vector>

#include "server/catalog/oid.hpp"
#include "server/catalog/shared_array.hpp"

namespace sdb::catalog {
namespace {

using Value = std::shared_ptr<const uint32_t>;
using Shared = SharedArray<Value>;
using Plain = std::map<Oid, uint32_t>;

struct Keys {
  Oid first;
  uint32_t count;
  uint32_t step;
};

struct Kept {
  Shared shared;
  Plain plain;
};

void ExpectSame(const Shared& shared, const Plain& plain) {
  auto expected = plain.begin();
  shared.ForEach([&](const Value& value) {
    ASSERT_NE(expected, plain.end());
    ASSERT_EQ(*value, expected->second);
    ++expected;
  });
  ASSERT_EQ(expected, plain.end());
  for (const auto& [oid, value] : plain) {
    ASSERT_TRUE(shared[oid]);
    ASSERT_EQ(*shared[oid], value);
  }
}

class SharedArrayTest : public ::testing::TestWithParam<Keys> {};

TEST_P(SharedArrayTest, BehavesLikeAPlainMapAndKeepsOldCopies) {
  constexpr uint32_t kSteps = 20'000;
  const auto [first, count, step_of_keys] = GetParam();
  std::mt19937 random{count};
  const auto key = [&] {
    return static_cast<Oid>(first + random() % count * step_of_keys);
  };
  Shared shared;
  Plain plain;
  std::vector<Kept> kept;
  for (uint32_t step = 0; step != kSteps; ++step) {
    const bool grows = step / 4'000 % 2 == 0;
    const auto oid = key();
    if (random() % 100 < (grows ? 30 : 75)) {
      shared.Erase(oid);
      plain.erase(oid);
    } else {
      const auto value = static_cast<uint32_t>(random());
      shared.Put(oid, std::make_shared<const uint32_t>(value));
      plain.insert_or_assign(oid, value);
    }
    if (step % 1'999 == 0) {
      kept.emplace_back(shared, plain);
    }
    const auto sought = key();
    const auto it = plain.find(sought);
    ASSERT_EQ(it != plain.end(), shared[sought] != nullptr);
    if (it != plain.end()) {
      ASSERT_EQ(*shared[sought], it->second);
    }
  }
  for (const auto& copy : kept) {
    ExpectSame(copy.shared, copy.plain);
  }
}

INSTANTIATE_TEST_SUITE_P(
  Keys, SharedArrayTest,
  ::testing::Values(Keys{.first = 7, .count = 5, .step = 1},
                    Keys{.first = kFirstStoredOid, .count = 700, .step = 1},
                    Keys{.first = kFirstSessionOid, .count = 5'000, .step = 3},
                    Keys{.first = 10, .count = 4'000, .step = 1'000'003},
                    Keys{.first = 0xFFFF'FFFF, .count = 3, .step = 1}));

TEST(SharedArrayTest, FindsNothingOutsideOfItsKeys) {
  Shared shared;
  EXPECT_FALSE(shared[0]);
  EXPECT_FALSE(shared[0xFFFF'FFFF]);
  shared.Erase(5);
  shared.Put(kFirstStoredOid + 3, std::make_shared<const uint32_t>(1));
  EXPECT_TRUE(shared[kFirstStoredOid + 3]);
  EXPECT_FALSE(shared[3]);
  EXPECT_FALSE(shared[kFirstSessionOid + kFirstStoredOid + 3]);
  shared.Erase(kFirstStoredOid + 3);
  EXPECT_FALSE(shared[kFirstStoredOid + 3]);
  shared.Put(4, std::make_shared<const uint32_t>(2));
  EXPECT_EQ(*shared[4], 2);
}

}  // namespace
}  // namespace sdb::catalog
