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

#include <cstddef>
#include <iresearch/types.hpp>
#include <limits>
#include <string_view>
#include <vector>

#include "search/hot_keys.h"

namespace {

using sdb::search::HotKeys;

constexpr std::string_view kLong = "a key longer than the inlined twelve bytes";

std::vector<irs::doc_id_t> Visit(
  const HotKeys& keys, irs::field_id field, std::string_view key,
  size_t limit = std::numeric_limits<size_t>::max()) {
  std::vector<irs::doc_id_t> docs;
  keys.ForEach(field, key, [&](irs::doc_id_t doc) {
    docs.push_back(doc);
    return docs.size() < limit;
  });
  return docs;
}

TEST(SearchHotKeys, VisitsTheRowsOfAKeyNewestFirst) {
  HotKeys keys;
  keys.Add(1, kLong, 1);
  keys.Add(1, "b", 2);
  keys.Add(1, kLong, 3);
  keys.Add(1, kLong, 5);
  EXPECT_EQ(Visit(keys, 1, kLong), (std::vector<irs::doc_id_t>{5, 3, 1}));
  EXPECT_EQ(Visit(keys, 1, "b"), (std::vector<irs::doc_id_t>{2}));
  EXPECT_TRUE(Visit(keys, 1, "c").empty());
  EXPECT_EQ(Visit(keys, 1, kLong, 2), (std::vector<irs::doc_id_t>{5, 3}));
}

TEST(SearchHotKeys, FieldsKeepTheirOwnKeysAndRows) {
  HotKeys keys;
  keys.Add(1, kLong, 1);
  keys.Add(2, kLong, 2);
  keys.Add(1, kLong, 3);
  keys.Add(2, kLong, 3);
  keys.Add(2, "b", 4);
  EXPECT_EQ(Visit(keys, 1, kLong), (std::vector<irs::doc_id_t>{3, 1}));
  EXPECT_EQ(Visit(keys, 2, kLong), (std::vector<irs::doc_id_t>{3, 2}));
  EXPECT_TRUE(Visit(keys, 1, "b").empty());
  EXPECT_EQ(Visit(keys, 2, "b"), (std::vector<irs::doc_id_t>{4}));
  EXPECT_TRUE(Visit(keys, 3, kLong).empty());
}

TEST(SearchHotKeys, ClearForgetsEveryKey) {
  HotKeys keys;
  keys.Add(1, kLong, 1);
  keys.Add(1, kLong, 2);
  keys.Clear();
  EXPECT_TRUE(Visit(keys, 1, kLong).empty());
  keys.Add(1, kLong, 7);
  EXPECT_EQ(Visit(keys, 1, kLong), (std::vector<irs::doc_id_t>{7}));
}

}  // namespace
