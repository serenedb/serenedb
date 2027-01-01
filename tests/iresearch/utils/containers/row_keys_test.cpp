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
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/empty_for.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/row_keys.hpp"

namespace {

TEST(RowKeysTest, NumbersTheKeysOfEveryRowInOrder) {
  std::vector<std::string> names;
  for (size_t i = 0; i < 100; ++i) {
    names.push_back("a rather long key " + std::to_string(i));
  }
  irs::containers::RowKeys<std::string_view> keys;
  for (const size_t count : {3, 16, 17, 100, 0, 1, 40, 16}) {
    SCOPED_TRACE(count);
    const auto key_of = [&](size_t number) -> std::string_view {
      return names[count - 1 - number];
    };
    keys.Start(2 * count);
    for (size_t i = 0; i < count; ++i) {
      ASSERT_EQ(keys.NumberOf(key_of(i), i, key_of), i);
      ASSERT_EQ(keys.NumberOf(key_of(i / 2), i + 1, key_of), i / 2);
    }
  }
}

TEST(RowKeysTest, FindsARepeatedKeyOfARow) {
  irs::containers::RowKeys<std::string> keys;
  for (const size_t count : {0, 1, 2, 3, 16, 17, 100, 16, 40}) {
    SCOPED_TRACE(count);
    std::vector<std::string> row;
    for (size_t i = 0; i < count; ++i) {
      row.push_back("a rather long key " + std::to_string(i));
    }
    const auto key_of = [&](size_t i) -> const std::string& { return row[i]; };
    ASSERT_TRUE(keys.AreDifferent(count, key_of));
    for (size_t i = 1; i < count; ++i) {
      for (const size_t j : {size_t{0}, i - 1}) {
        const auto kept = std::exchange(row[i], row[j]);
        ASSERT_FALSE(keys.AreDifferent(count, key_of)) << i << ' ' << j;
        row[i] = kept;
      }
    }
  }
}

TEST(EmptyForTest, FreesOnlyATableFarTooLarge) {
  irs::containers::FlatHashSet<int> numbers;
  numbers.reserve(1000);
  const auto capacity = numbers.capacity();
  for (const size_t next : {1000, 500, 200}) {
    numbers.insert(7);
    irs::containers::EmptyFor(numbers, next);
    EXPECT_TRUE(numbers.empty());
    EXPECT_EQ(numbers.capacity(), capacity) << next;
  }
  numbers.insert(7);
  irs::containers::EmptyFor(numbers, 10);
  EXPECT_TRUE(numbers.empty());
  EXPECT_LT(numbers.capacity(), 100);
  irs::containers::EmptyFor(numbers, 1000);
  EXPECT_EQ(numbers.capacity(), capacity);
}

}  // namespace
