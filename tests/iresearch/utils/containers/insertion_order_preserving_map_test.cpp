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
#include <iterator>
#include <string>

#include "gtest/gtest.h"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"

namespace {

using duckdb::InsertionOrderPreservingMap;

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
