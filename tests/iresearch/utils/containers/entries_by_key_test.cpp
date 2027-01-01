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

#include <string>

#include "iresearch/utils/containers/entries_by_key.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace {

TEST(EntriesByKeyTest, SortsAMapByItsKeys) {
  irs::containers::FlatHashMap<int, std::string> texts;
  for (int key = 0; key < 1000; ++key) {
    texts.emplace(key * 7919 % 1000, "text");
  }
  int expected = 0;
  for (auto* entry : irs::containers::EntriesByKey(texts)) {
    EXPECT_EQ(entry->first, expected++);
    entry->second = "changed";
  }
  EXPECT_EQ(expected, 1000);
  EXPECT_EQ(texts.at(500), "changed");
}

TEST(EntriesByKeyTest, SortsASet) {
  const irs::containers::FlatHashSet<std::string> names{"b", "c", "a"};
  std::string all;
  for (const auto* name : irs::containers::EntriesByKey(names)) {
    all += *name;
  }
  EXPECT_EQ(all, "abc");
}

}  // namespace
