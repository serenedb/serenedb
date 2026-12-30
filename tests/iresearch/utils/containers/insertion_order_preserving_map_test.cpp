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

#include <random>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"

namespace {

using Map = duckdb::InsertionOrderPreservingMap<int>;

TEST(InsertionOrderPreservingMapTest, FindsWhatAVectorOfPairsHolds) {
  std::mt19937_64 random{20261230};
  Map map;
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
  duckdb::InsertionOrderPreservingMap<Picky> map;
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

}  // namespace
