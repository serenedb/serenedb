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
/// Copyright holder is SereneDB GmbH
////////////////////////////////////////////////////////////////////////////////

#include <array>
#include <cstdint>
#include <functional>
#include <iterator>
#include <random>
#include <set>
#include <vector>

#include "iresearch/utils/containers/ranked_multiset.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using Multiset = irs::RankedMultiset<int64_t, std::less<>, 256>;

void ExpectSame(const Multiset& set, const std::multiset<int64_t>& reference) {
  ASSERT_EQ(set.Size(), reference.size());
  size_t rank = 0;
  for (auto it = reference.begin(); it != reference.end(); ++it, ++rank) {
    ASSERT_EQ(set.Select(rank), *it) << "rank " << rank;
    if (const auto next = std::next(it); next != reference.end()) {
      ASSERT_EQ(set.SelectWithNext(rank), (std::array{*it, *next}))
        << "rank " << rank;
    }
  }
}

void ExpectSampled(const Multiset& set, const std::multiset<int64_t>& reference,
                   std::mt19937_64& rng) {
  ASSERT_EQ(set.Size(), reference.size());
  if (reference.empty()) {
    return;
  }
  const auto rank = rng() % reference.size();
  ASSERT_EQ(set.Select(rank), *std::next(reference.begin(), rank));
}

TEST(ranked_multiset_test, matches_a_multiset_under_random_updates) {
  std::mt19937_64 rng{20261218};
  constexpr uint64_t kDomains[] = {3, 100, 1 << 30};
  for (const auto domain : kDomains) {
    Multiset set;
    std::multiset<int64_t> reference;
    std::vector<int64_t> present;
    size_t target = 0;
    for (size_t step = 0; step != 60000; ++step) {
      if (step % 5000 == 0) {
        target = rng() % 4000;
      }
      const bool insert =
        present.empty() ||
        (present.size() < target ? rng() % 4 != 0 : rng() % 4 == 0);
      if (insert) {
        const auto value = static_cast<int64_t>(rng() % domain);
        set.Insert(value);
        reference.insert(value);
        present.push_back(value);
      } else {
        const auto at = rng() % present.size();
        const auto value = present[at];
        present[at] = present.back();
        present.pop_back();
        ASSERT_EQ(set.Erase(value), value);
        reference.erase(reference.find(value));
      }
      ExpectSampled(set, reference, rng);
      if (step % 997 == 0) {
        ExpectSame(set, reference);
      }
    }
    ExpectSame(set, reference);
    while (!present.empty()) {
      const auto value = present.back();
      present.pop_back();
      ASSERT_EQ(set.Erase(value), value);
      reference.erase(reference.find(value));
      ExpectSampled(set, reference, rng);
    }
    EXPECT_EQ(set.Size(), 0U);
  }
}

TEST(ranked_multiset_test, slides_over_sorted_and_reversed_rows) {
  constexpr int64_t kDirections[] = {1, -1};
  constexpr size_t kWidths[] = {1, 2, 63, 64, 65, 1000};
  for (const auto direction : kDirections) {
    for (const auto width : kWidths) {
      Multiset set;
      std::multiset<int64_t> reference;
      for (int64_t row = 0; row != 5000; ++row) {
        set.Insert(direction * row);
        reference.insert(direction * row);
        if (reference.size() > width) {
          const auto leaving = direction * (row - static_cast<int64_t>(width));
          ASSERT_EQ(set.Erase(leaving), leaving);
          reference.erase(reference.find(leaving));
        }
        ASSERT_EQ(set.Size(), reference.size());
        ASSERT_EQ(set.Select(0), *reference.begin());
        ASSERT_EQ(set.Select(set.Size() - 1), *reference.rbegin());
        ASSERT_EQ(set.Select(set.Size() / 2),
                  *std::next(reference.begin(), reference.size() / 2));
      }
      ExpectSame(set, reference);
    }
  }
}

TEST(ranked_multiset_test, loads_staged_values_and_keeps_updating) {
  std::mt19937_64 rng{20261219};
  constexpr size_t kSizes[] = {0, 1, 2, 47, 48, 49, 97, 1000, 20000};
  Multiset set;
  for (const auto size : kSizes) {
    std::multiset<int64_t> reference;
    std::vector<int64_t> present;
    set.Insert(-1);
    for (size_t i = 0; i != size; ++i) {
      const auto value = static_cast<int64_t>(rng() % (size / 2 + 1));
      set.Stage(value);
      reference.insert(value);
      present.push_back(value);
    }
    set.Load();
    ExpectSame(set, reference);
    for (size_t step = 0; step != 3000; ++step) {
      if (present.empty() || rng() % 2) {
        const auto value = static_cast<int64_t>(rng() % (size + 1));
        set.Insert(value);
        reference.insert(value);
        present.push_back(value);
      } else {
        const auto at = rng() % present.size();
        const auto value = present[at];
        present[at] = present.back();
        present.pop_back();
        ASSERT_EQ(set.Erase(value), value);
        reference.erase(reference.find(value));
      }
      ExpectSampled(set, reference, rng);
    }
    ExpectSame(set, reference);
  }
}

TEST(ranked_multiset_test, loads_nothing_into_an_unused_set) {
  Multiset set;
  set.Load();
  EXPECT_EQ(set.Size(), 0U);
  set.Insert(42);
  ExpectSame(set, {42});
}

TEST(ranked_multiset_test, is_reused_after_clear) {
  Multiset set;
  std::multiset<int64_t> reference;
  for (size_t round = 0; round != 3; ++round) {
    set.Clear();
    reference.clear();
    for (int64_t value = 0; value != 3000; ++value) {
      set.Insert(value * 7919 % 3001);
      reference.insert(value * 7919 % 3001);
    }
    ExpectSame(set, reference);
  }
  set.Clear();
  EXPECT_EQ(set.Size(), 0U);
  set.Insert(42);
  EXPECT_EQ(set.Size(), 1U);
  EXPECT_EQ(set.Select(0), 42);
}

}  // namespace
