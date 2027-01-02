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

#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/containers/find_or_make.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace {

TEST(FindOrMakeTest, MakesAnElementOnce) {
  irs::containers::FlatHashMap<std::string, int> numbers;
  int made = 0;
  const auto number_of = [&](std::string_view name) {
    return irs::containers::FindOrMake(
             numbers, name,
             [&] { return std::pair{std::string{name}, ++made}; })
      ->second;
  };
  EXPECT_EQ(number_of("one"), 1);
  EXPECT_EQ(number_of("two"), 2);
  EXPECT_EQ(number_of("one"), 1);
  EXPECT_EQ(made, 2);
  EXPECT_EQ(numbers.size(), 2);
}

TEST(FindOrMakeTest, AFailureLeavesTheTableAsItWas) {
  irs::containers::FlatHashMap<int, std::unique_ptr<std::string>> texts;
  for (int key = 0; key < 1000; ++key) {
    EXPECT_THROW(irs::containers::FindOrMake(
                   texts, key,
                   [] -> std::pair<int, std::unique_ptr<std::string>> {
                     throw std::runtime_error{"no text"};
                   }),
                 std::runtime_error);
    ASSERT_EQ(texts.size(), key);
    ASSERT_FALSE(texts.contains(key));
    const auto made = irs::containers::FindOrMake(texts, key, [&] {
      return std::pair{key, std::make_unique<std::string>("text")};
    });
    ASSERT_EQ(made->first, key);
    ASSERT_EQ(*made->second, "text");
  }
}

TEST(FindOrMakeTest, WorksOnSets) {
  irs::containers::FlatHashSet<std::string> names;
  const auto make = [] { return std::string{"name"}; };
  EXPECT_EQ(*irs::containers::FindOrMake(names, std::string_view{"name"}, make),
            "name");
  EXPECT_EQ(irs::containers::FindOrMake(names, std::string_view{"name"}, make),
            names.begin());
  EXPECT_EQ(names.size(), 1);
}

}  // namespace
