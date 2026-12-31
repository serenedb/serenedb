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

#include <absl/algorithm/container.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <iterator>
#include <random>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"

namespace {

using duckdb::InsertionOrderPreservingMap;

TEST(InsertionOrderPreservingMapTest, FindsWhatAVectorOfPairsHolds) {
  std::mt19937_64 random{20261230};
  InsertionOrderPreservingMap<int> map;
  std::vector<std::pair<std::string, int>> expected;
  for (int step = 0; step < 5000; ++step) {
    const auto key = std::to_string(random() % 100);
    const auto known = absl::c_find_if(
      expected, [&](const auto& entry) { return entry.first == key; });
    switch (random() % 4) {
      case 0: {
        ASSERT_EQ(map.erase(key), known != expected.end());
        if (known != expected.end()) {
          expected.erase(known);
        }
        break;
      }
      case 1: {
        const auto [entry, is_new] = map.insert_or_assign(key, step);
        ASSERT_EQ(is_new, known == expected.end());
        ASSERT_EQ(entry->second, step);
        if (is_new) {
          expected.emplace_back(key, step);
        } else {
          known->second = step;
        }
        break;
      }
      case 2: {
        const auto [entry, is_new] = map.insert(key, step);
        ASSERT_EQ(is_new, known == expected.end());
        if (is_new) {
          expected.emplace_back(key, step);
        } else {
          ASSERT_EQ(entry->second, known->second);
        }
        break;
      }
      default:
        ASSERT_EQ(map.contains(key), known != expected.end());
        if (known != expected.end()) {
          ASSERT_EQ(map.at(key), known->second);
          ASSERT_EQ(map.find(key) - map.begin(), known - expected.begin());
        }
    }
    ASSERT_TRUE(absl::c_equal(map, expected)) << step;
  }
}

struct Picky {
  Picky(int value) : value{value} {
    if (value < 0) {
      throw std::invalid_argument{"negative"};
    }
  }

  int value;
};

TEST(InsertionOrderPreservingMapTest, AnEntryThatThrowsIsNotAdded) {
  InsertionOrderPreservingMap<Picky> map;
  map.try_emplace("a", 1);
  EXPECT_THROW(map.try_emplace("b", -1), std::invalid_argument);
  EXPECT_FALSE(map.contains("b"));
  EXPECT_EQ(map.size(), 1);
  map.try_emplace("c", 3);
  EXPECT_TRUE(map.try_emplace("b", 2).second);
  EXPECT_EQ(map.at("a").value, 1);
  EXPECT_EQ(map.at("b").value, 2);
  EXPECT_EQ(map.at("c").value, 3);
}

void InsertWithDuplicate(auto& map) {
  map.insert("a", 1);
  map.insert("b", 2);
  map.insert("c", 3);
  map.insert("b", 4);
}

TEST(InsertionOrderPreservingMapTest,
     DuplicateInsertionPreservesOrderAfterErase) {
  InsertionOrderPreservingMap<int> map;
  InsertWithDuplicate(map);
  const auto pos = map.find(std::string{"c"});
  ASSERT_NE(pos, map.end());
  map.erase(pos);
  ASSERT_EQ(std::distance(map.begin(), map.end()), 2);
  EXPECT_EQ(map.begin()->first, "a");
  EXPECT_EQ(std::next(map.begin())->first, "b");
  EXPECT_EQ(std::next(map.begin())->second, 2);
}

TEST(InsertionOrderPreservingMapTest, ReinsertThenEraseTwoKeys) {
  InsertionOrderPreservingMap<uint64_t> map;
  InsertWithDuplicate(map);
  auto pos = map.find("c");
  ASSERT_NE(pos, map.end());
  map.erase(pos);
  ASSERT_EQ(std::distance(map.begin(), map.end()), 2);

  InsertWithDuplicate(map);
  for (const auto* key : {"c", "b"}) {
    pos = map.find(key);
    ASSERT_NE(pos, map.end());
    map.erase(pos);
  }
  ASSERT_EQ(std::distance(map.begin(), map.end()), 1);
  EXPECT_EQ(map.begin()->first, "a");
  EXPECT_EQ(map.find("b"), map.end());
}

}  // namespace
