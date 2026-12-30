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

#include <array>
#include <cstddef>
#include <iterator>
#include <random>
#include <vector>

#include "iresearch/utils/containers/sort_unique.hpp"
#include "server/optimizer/join_order/join_relation_set.hpp"

namespace {

using duckdb::JoinRelationSet;
using duckdb::RelationIndex;
using Relations = std::vector<RelationIndex>;

constexpr size_t kMostRelations = 300;

Relations RandomRelations(std::mt19937_64& random) {
  constexpr std::array<size_t, 4> kRanges = {5, 64, 130, kMostRelations};
  const auto range = kRanges[random() % kRanges.size()];
  Relations relations;
  for (auto count = random() % 6; count != 0; --count) {
    relations.emplace_back(random() % range);
  }
  return relations;
}

Relations Sorted(Relations relations) {
  irs::containers::SortUnique(relations);
  return relations;
}

TEST(JoinRelationSetTest, AnswersAsSortedListsOfRelationsDo) {
  std::mt19937_64 random{20261230};
  duckdb::JoinRelationSetManager sets;
  for (int step = 0; step < 20'000; ++step) {
    const auto in_any_order = RandomRelations(random);
    const auto a = Sorted(in_any_order);
    const auto b = Sorted(RandomRelations(random));
    const auto c = Sorted(RandomRelations(random));
    auto& left = sets.GetJoinRelation(in_any_order);
    auto& right = sets.GetJoinRelation(b);
    auto& other = sets.GetJoinRelation(c);

    ASSERT_EQ(left.Empty(), a.empty());
    ASSERT_TRUE(absl::c_equal(left.AsSpan(), a));
    const RelationIndex relation{random() % (kMostRelations + 100)};
    ASSERT_EQ(left.Contains(relation), absl::c_linear_search(a, relation));

    Relations both;
    absl::c_set_union(a, b, std::back_inserter(both));
    Relations common;
    absl::c_set_intersection(a, b, std::back_inserter(common));
    Relations rest;
    absl::c_set_difference(a, b, std::back_inserter(rest));
    ASSERT_EQ(&sets.Union(left, right), &sets.GetJoinRelation(both));
    ASSERT_EQ(&sets.Intersection(left, right), &sets.GetJoinRelation(common));
    ASSERT_EQ(&sets.Difference(left, right), &sets.GetJoinRelation(rest));

    ASSERT_EQ(JoinRelationSet::Intersects(left, right), !common.empty());
    ASSERT_EQ(JoinRelationSet::IsSubset(left, right), common == b);
    ASSERT_EQ(JoinRelationSet::IsSubsetOfUnion(left, right, other),
              absl::c_includes(both, c));
  }
}

}  // namespace
