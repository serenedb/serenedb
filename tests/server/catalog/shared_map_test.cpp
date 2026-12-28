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
#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "server/catalog/shared_map.hpp"

namespace sdb::catalog {
namespace {

using Shared = SharedMap<std::string, uint32_t>;
using Plain = std::map<std::string, uint32_t>;

struct Kept {
  Shared shared;
  Plain plain;
};

Plain EntriesIn(const Shared& shared, const std::string& from,
                const std::string& to) {
  Plain entries;
  shared.ForEachWhile(
    from, [&](const std::string& key) { return key < to; },
    [&](const std::string& key, uint32_t value) {
      EXPECT_TRUE(entries.empty() || entries.rbegin()->first < key);
      entries.emplace(key, value);
    });
  return entries;
}

Plain EntriesIn(const Plain& plain, const std::string& from,
                const std::string& to) {
  return from < to ? Plain{plain.lower_bound(from), plain.lower_bound(to)}
                   : Plain{};
}

class SharedMapTest : public ::testing::TestWithParam<uint32_t> {};

TEST_P(SharedMapTest, BehavesLikeAPlainMapAndKeepsOldCopies) {
  constexpr uint32_t kSteps = 20'000;
  std::mt19937 random{GetParam()};
  const auto key = [&] { return absl::StrCat(random() % GetParam()); };
  Shared shared;
  Plain plain;
  std::vector<Kept> kept;
  for (uint32_t step = 0; step != kSteps; ++step) {
    const bool grows = step / 4'000 % 2 == 0;
    if (random() % 100 < (grows ? 30 : 75)) {
      const auto erased = key();
      ASSERT_EQ(shared.Erase(erased), plain.erase(erased) != 0);
    } else {
      auto put = key();
      const auto value = static_cast<uint32_t>(random());
      shared.Put(put, value);
      plain.insert_or_assign(std::move(put), value);
    }
    if (step % 1'999 == 0) {
      kept.emplace_back(shared, plain);
    }
    if (step % 499 == 0) {
      const auto from = key();
      const auto to = key();
      ASSERT_EQ(EntriesIn(shared, from, to), EntriesIn(plain, from, to));
      const auto* found = shared.Find(from);
      const auto it = plain.find(from);
      ASSERT_EQ(found != nullptr, it != plain.end());
      if (found) {
        ASSERT_EQ(*found, it->second);
      }
    }
  }
  for (const auto& copy : kept) {
    ASSERT_EQ(EntriesIn(copy.shared, {}, "a"), copy.plain);
  }
}

INSTANTIATE_TEST_SUITE_P(Keys, SharedMapTest,
                         ::testing::Values(5, 60, 700, 20'000));

}  // namespace
}  // namespace sdb::catalog
