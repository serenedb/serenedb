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

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <thread>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/bitset/of.hpp"
#include "iresearch/search/boolean/conjunction.hpp"
#include "iresearch/search/queries/boolean.hpp"
#include "iresearch/search/queries/multiterm.hpp"
#include "iresearch/search/queries/multiterm_state.hpp"
#include "tests/iresearch/formats/empty_term_reader.hpp"

namespace {

using irs::detail::BitsetStorage;
using irs::detail::FoldKey;
using irs::detail::FoldPtr;
using irs::detail::FoldReach;
using irs::detail::FoldReachScope;
using irs::detail::SegmentFolds;

constexpr irs::doc_id_t kDocs = 1000;
constexpr irs::doc_id_t kUnitDocs = 100;

FoldPtr MakeSet(bool) { return std::make_shared<const BitsetStorage>(kDocs); }

TEST(SegmentFoldsTest, plans_of_one_segment_share_a_set_built_once) {
  const std::vector<int> terms(8);
  SegmentFolds folds{1.0};
  std::atomic_int built{0};
  std::atomic_bool go{false};
  std::vector<FoldPtr> seen(8);
  std::vector<std::thread> plans;
  for (auto& set : seen) {
    plans.emplace_back([&] {
      const FoldReachScope reach{{kUnitDocs, &folds}};
      go.wait(false);
      set = irs::detail::MakeFold(
        {.terms = terms.data(), .term_count = terms.size()}, [&](bool) {
          ++built;
          return MakeSet(true);
        });
    });
  }
  go = true;
  go.notify_all();
  for (auto& plan : plans) {
    plan.join();
  }
  EXPECT_EQ(1, built);
  for (const auto& set : seen) {
    ASSERT_TRUE(set);
    EXPECT_EQ(seen.front(), set);
  }
}

TEST(SegmentFoldsTest, a_set_is_told_apart_by_what_it_holds) {
  const std::vector<int> terms(8);
  const std::vector<int> filters(8);
  SegmentFolds folds{1.0};
  const FoldReachScope reach{{kUnitDocs, &folds}};
  const FoldKey keys[]{
    {.terms = terms.data(), .term_count = 8},
    {.terms = terms.data(), .term_count = 1},
    {.terms = terms.data() + 1, .term_count = 1},
    {.filters = filters.data(), .filter_count = 8},
    {.terms = terms.data(),
     .filters = filters.data(),
     .term_count = 8,
     .filter_count = 8},
    {.terms = terms.data(), .term_count = 8, .masked = true},
  };
  std::vector<FoldPtr> sets;
  for (const auto& key : keys) {
    auto set = irs::detail::MakeFold(key, MakeSet);
    for (const auto& other : sets) {
      EXPECT_NE(other, set);
    }
    sets.push_back(std::move(set));
  }
  for (size_t i = 0; i != sets.size(); ++i) {
    EXPECT_EQ(sets[i], irs::detail::MakeFold(keys[i], MakeSet));
  }
}

TEST(SegmentFoldsTest, a_plan_keeps_its_set_after_the_segment_is_done) {
  const std::vector<int> terms(8);
  const FoldKey key{.terms = terms.data(), .term_count = terms.size()};
  SegmentFolds folds{1.0};
  const FoldReachScope reach{{kUnitDocs, &folds}};
  const auto kept = irs::detail::MakeFold(key, MakeSet);
  const std::weak_ptr dropped =
    irs::detail::MakeFold({.terms = terms.data(), .term_count = 1}, MakeSet);
  EXPECT_FALSE(dropped.expired());
  folds.Clear();
  EXPECT_TRUE(dropped.expired());
  EXPECT_EQ(1, kept.use_count());
  EXPECT_NE(kept, irs::detail::MakeFold(key, MakeSet));
}

TEST(SegmentFoldsTest, a_shared_set_is_built_as_one_plan_of_the_segment) {
  const std::vector<int> terms(8);
  const FoldKey key{.terms = terms.data(), .term_count = terms.size()};
  SegmentFolds folds{0.25};
  const FoldReachScope reach{{kUnitDocs, &folds}};
  EXPECT_FALSE(irs::detail::FoldReachesSegment(kDocs));
  EXPECT_EQ(0.25, irs::detail::FoldShare(kDocs));
  irs::detail::MakeFold(key, [](bool) {
    EXPECT_TRUE(irs::detail::FoldReachesSegment(kDocs));
    EXPECT_EQ(1.0, irs::detail::FoldShare(kDocs));
    return MakeSet(true);
  });
  EXPECT_FALSE(irs::detail::FoldReachesSegment(kDocs));
}

TEST(SegmentFoldsTest, only_plans_that_can_share_build_a_set_to_share) {
  const auto built_shared = [](FoldReach reach) {
    const FoldReachScope scope{reach};
    const std::array<int, 1> terms{};
    bool shared = false;
    irs::detail::MakeFold({.terms = terms.data(), .term_count = 1},
                          [&](bool share) {
                            shared = share;
                            return MakeSet(share);
                          });
    return shared;
  };
  SegmentFolds part{0.25};
  SegmentFolds whole{1.0};
  EXPECT_TRUE(built_shared({1, &part}));
  EXPECT_TRUE(built_shared({0, &whole}));
  EXPECT_FALSE(built_shared(1));
}

TEST(SegmentFoldsTest, a_built_set_is_found_until_the_segment_is_done) {
  const std::vector<int> terms(8);
  const FoldKey key{.terms = terms.data(), .term_count = terms.size()};
  EXPECT_FALSE(irs::detail::FoldIsBuilt(key));
  SegmentFolds folds{0.25};
  const FoldReachScope reach{{kUnitDocs, &folds}};
  EXPECT_FALSE(irs::detail::FoldIsBuilt(key));
  irs::detail::MakeFold(key, [&](bool) {
    EXPECT_FALSE(folds.Has(key));
    return MakeSet(true);
  });
  EXPECT_TRUE(irs::detail::FoldIsBuilt(key));
  EXPECT_FALSE(
    irs::detail::FoldIsBuilt({.terms = terms.data(), .term_count = 1}));
  folds.Clear();
  EXPECT_FALSE(irs::detail::FoldIsBuilt(key));
}

std::vector<irs::MultiTermState::Entry> Lists(size_t count, uint32_t docs,
                                              irs::doc_id_t span) {
  return std::vector<irs::MultiTermState::Entry>(
    count, {.cookie = {.docs_count = docs, .first = 1, .last = span}});
}

constexpr irs::doc_id_t kSegment = 8'000'000;

TEST(SegmentFoldsTest, a_list_is_costed_by_the_docs_between_its_ends) {
  const auto extent = [](uint32_t docs, irs::doc_id_t span) {
    const auto terms = Lists(1, docs, span);
    return irs::detail::SumExtents(std::span{terms}, kSegment);
  };
  const auto one = extent(1, 1);
  EXPECT_EQ(1, one.read);
  EXPECT_EQ(1, one.windows);
  const auto far = extent(2, kSegment);
  EXPECT_EQ(2, far.read);
  EXPECT_EQ(2, far.windows);
  EXPECT_EQ(irs::detail::kPlanMissCost + irs::detail::kPlanProbeCost,
            far.probe);
  const auto spread = extent(4'096, kSegment);
  EXPECT_EQ(4'096 + irs::detail::kPlanReadCost, spread.read);
  EXPECT_EQ(4'096, spread.docs);
  EXPECT_EQ(irs::detail::SegmentWords(kSegment), spread.build);
  EXPECT_EQ(irs::detail::SegmentWindows(kSegment), spread.windows);
  const auto packed = extent(4'096, 4'096);
  EXPECT_EQ(64 + 16 + 1, packed.read);
  EXPECT_EQ(2, packed.windows);
  EXPECT_EQ(spread.build + 16 * irs::detail::kPlanClusterCost, packed.build);
  EXPECT_LT(packed.probe, far.probe);
  EXPECT_GT(packed.probe, irs::detail::kPlanMissCost);
  const auto dense = extent(kSegment / 2, kSegment);
  EXPECT_EQ(irs::detail::SegmentWords(kSegment) +
              kSegment / 2 / irs::doc_limits::kBlockSize,
            dense.read);
  EXPECT_EQ(spread.build, dense.build);
}

TEST(SegmentFoldsTest, plans_of_one_segment_measure_the_lists_once) {
  auto terms = Lists(8, 4'096, kSegment);
  const auto read = [&] {
    return irs::detail::ExtentsOf(std::span{terms}, kSegment).read;
  };
  const auto before = read();
  SegmentFolds folds{0.25};
  const FoldReachScope reach{{kUnitDocs, &folds}};
  EXPECT_EQ(before, read());
  terms.front().cookie.docs_count = 1;
  EXPECT_EQ(before, read());
  folds.Clear();
  EXPECT_GT(before, read());
}

TEST(SegmentFoldsTest, a_row_is_asked_about_until_a_list_has_it) {
  const auto probe = [](size_t lists, uint32_t docs) {
    const auto terms = Lists(lists, docs, kSegment);
    return irs::detail::SumExtents(std::span{terms}, kSegment).probe;
  };
  EXPECT_EQ(probe(1, 1), probe(1, kSegment / 2));
  EXPECT_EQ(1.5 * probe(1, 1), probe(2, kSegment / 2));
  EXPECT_EQ(probe(1, 1), probe(100, kSegment));
}

TEST(SegmentFoldsTest, a_list_is_found_among_those_that_check_it) {
  using irs::Occur;
  using irs::detail::PostingClause;
  const irs::EmptyTermReader field{kDocs};
  const irs::EmptyTermReader other{kDocs};
  const auto& segment = irs::SegmentView::Empty();
  const irs::PostingMeta lead{.docs_count = 8, .first = 1, .last = 90};
  const irs::PostingMeta rest{.docs_count = 9, .first = 1, .last = 90};
  const auto held = [&](const irs::QueryBuilder& child,
                        const irs::PostingMeta& list) {
    return irs::detail::HoldsList(
      child, irs::MultiTermState::Entry{.cookie = list}, field);
  };
  const auto terms = [&](const irs::TermReader& reader) {
    auto query = std::make_unique<irs::MultiTermQuery>(
      segment, irs::kNoBoost, irs::ScoreMergeType::Sum,
      irs::TrackedAllocator<char>{});
    query->State().Prepare(&reader);
    query->State().Terms().push_back({.cookie = rest});
    query->State().Terms().push_back({.cookie = lead});
    return query;
  };
  const auto many = terms(field);
  EXPECT_TRUE(held(*many, lead));
  EXPECT_FALSE(held(*many, {.docs_count = 8, .first = 2, .last = 90}));
  EXPECT_FALSE(held(*terms(other), lead));

  const auto either = [&](Occur occur, uint32_t min_match, Occur also) {
    irs::BooleanQuery::Clauses clauses;
    clauses[irs::OccurIndex(occur)].postings = {
      PostingClause{irs::TermState{&field, rest}},
      PostingClause{irs::TermState{&field, lead}}};
    if (also != occur) {
      clauses[irs::OccurIndex(also)].postings = {
        PostingClause{irs::TermState{&field, rest}}};
    }
    return std::make_unique<irs::BooleanQuery>(
      segment, std::move(clauses), min_match, min_match, irs::kNoBoost, 0, 0, 0,
      irs::ScoreMergeType::Sum);
  };
  EXPECT_TRUE(held(*either(Occur::Should, 1, Occur::Should), lead));
  EXPECT_FALSE(held(*either(Occur::Should, 1, Occur::Should),
                    {.docs_count = 8, .first = 2, .last = 90}));
  EXPECT_FALSE(held(*either(Occur::Should, 2, Occur::Should), lead));
  EXPECT_FALSE(held(*either(Occur::Should, 1, Occur::Must), lead));
  EXPECT_FALSE(held(*either(Occur::Should, 1, Occur::MustNot), lead));
  EXPECT_FALSE(held(*either(Occur::Must, 0, Occur::Must), lead));
  EXPECT_FALSE(held(*irs::QueryBuilder::Empty(), lead));

  SegmentFolds folds{0.25};
  const FoldReachScope reach{{kUnitDocs, &folds}};
  EXPECT_TRUE(held(*many, lead));
  irs::detail::MakeFold(
    irs::detail::TermsKey(
      std::span<const irs::MultiTermState::Entry>{many->State().Terms()}),
    MakeSet);
  EXPECT_FALSE(held(*many, lead));
}

TEST(SegmentFoldsTest, a_condition_lets_its_share_of_the_rows_through) {
  EXPECT_EQ(250, irs::detail::RowsLeft(1'000, 25, 100));
  EXPECT_EQ(1'000, irs::detail::RowsLeft(1'000, 200, 100));
  EXPECT_EQ(1, irs::detail::RowsLeft(1'000, 0, 100));
  EXPECT_EQ(1, irs::detail::RowsLeft(1'000, 5, 0));
}

TEST(SegmentFoldsTest, leading_lists_share_a_set_when_each_plan_opens_many) {
  const auto shared = [](size_t lists, uint32_t docs, double share,
                         irs::doc_id_t span = kSegment) {
    const auto terms = Lists(lists, docs, span);
    return irs::detail::SharedFoldIsFaster(std::span{terms}, share, kSegment);
  };
  EXPECT_TRUE(shared(500'000, 1, 1.0 / 16));
  EXPECT_TRUE(shared(500'000, 16, 1.0 / 16));
  EXPECT_TRUE(shared(7'812, 1'024, 1.0 / 16));
  EXPECT_FALSE(shared(1'953, 4'096, 1.0 / 16));
  EXPECT_FALSE(shared(122, 16, 1.0 / 16));
  EXPECT_TRUE(shared(1'953, 4'096, 1.0 / 2));
  EXPECT_FALSE(shared(122, 65'536, 1.0 / 4));
  EXPECT_TRUE(shared(31'250, 256, 1.0 / 66));
  EXPECT_FALSE(shared(7'812, 1'024, 1.0 / 66));
}

TEST(SegmentFoldsTest, leading_lists_in_one_place_are_cheap_to_read) {
  const auto shared = [](size_t lists, uint32_t docs, irs::doc_id_t span) {
    const auto terms = Lists(lists, docs, span);
    return irs::detail::SharedFoldIsFaster(std::span{terms}, 1.0 / 8, kSegment);
  };
  EXPECT_FALSE(shared(1'953, 4'096, kSegment));
  EXPECT_FALSE(shared(1'953, 4'096, 4'096));
  EXPECT_TRUE(shared(7'812, 1'024, 1'024));
  EXPECT_TRUE(shared(400, 1'024, kSegment));
  EXPECT_FALSE(shared(400, 1'024, 1'024));
}

TEST(SegmentFoldsTest, probed_lists_share_a_set_when_opening_them_costs_more) {
  const auto shared = [](size_t lists, uint32_t docs, double probes,
                         irs::doc_id_t span = kSegment) {
    const auto terms = Lists(lists, docs, span);
    return irs::detail::FoldProbeIsFaster(
      std::span<const irs::MultiTermState::Entry>{terms}, probes, 1.0 / 16,
      kSegment, irs::detail::kFoldMargin);
  };
  EXPECT_TRUE(shared(500'000, 1, 1));
  EXPECT_TRUE(shared(31'250, 192, 1));
  EXPECT_FALSE(shared(31'250, 256, 1));
  EXPECT_FALSE(shared(122, 256, 1));
  EXPECT_FALSE(shared(7'812, 1'024, 1'024));
  EXPECT_TRUE(shared(7'812, 1'024, 16'384));
  EXPECT_FALSE(shared(1'953, 4'096, 16'384));
  EXPECT_TRUE(shared(1'953, 4'096, 65'536));
  EXPECT_FALSE(shared(1'953, 4'096, 1, 4'096));
  EXPECT_TRUE(shared(7'812, 1'024, 1, 1'024));
  EXPECT_FALSE(shared(122, 65'536, 65'536));
  EXPECT_FALSE(shared(122, 65'536, 16'384, 65'536));
  EXPECT_FALSE(shared(122, 65'536, 65'536, 65'536));
  EXPECT_TRUE(shared(122, 65'536, 262'144, 65'536));
  EXPECT_FALSE(shared(3, 2'000'000, 65'536));
  EXPECT_TRUE(shared(3, 2'000'000, 2'000'000));
}

TEST(SegmentFoldsTest, a_unit_without_shared_sets_probes_the_lists) {
  const std::vector<irs::MultiTermState::Entry> terms(
    1'000, {.cookie = {.docs_count = 1}});
  const std::span<const irs::MultiTermState::Entry> lists{terms};
  EXPECT_TRUE(irs::detail::TakeProbeBitset(lists, nullptr, kDocs, 2));
  const FoldReachScope unit{kUnitDocs};
  EXPECT_FALSE(irs::detail::TakeProbeBitset(lists, nullptr, kDocs, 2));
  SegmentFolds folds{0.25};
  const FoldReachScope reach{{kUnitDocs, &folds}};
  EXPECT_TRUE(irs::detail::TakeProbeBitset(lists, nullptr, kDocs, 2));
}

TEST(SegmentFoldsTest, a_shared_set_pays_off_wherever_the_rows_lie) {
  SegmentFolds folds{1.0 / 16};
  const FoldReachScope reach{{kUnitDocs, &folds}};
  const auto shared = [](size_t lists, uint32_t docs, uint64_t rows) {
    const auto terms = Lists(lists, docs, kSegment);
    return irs::detail::TakeProbeBitset(
      std::span<const irs::MultiTermState::Entry>{terms}, nullptr, kSegment,
      rows);
  };
  EXPECT_FALSE(shared(111, 1'240, 100'000));
  EXPECT_FALSE(shared(1'953, 4'096, 40'000));
  EXPECT_TRUE(shared(1'953, 4'096, 400'000));
  EXPECT_TRUE(shared(31'250, 128, 1));
}

TEST(SegmentFoldsTest, a_plan_on_its_own_builds_its_own_set) {
  const std::vector<int> terms(8);
  const FoldKey key{.terms = terms.data(), .term_count = terms.size()};
  EXPECT_EQ(1.0, irs::detail::FoldShare(kDocs));
  EXPECT_NE(irs::detail::MakeFold(key, MakeSet),
            irs::detail::MakeFold(key, MakeSet));
  const FoldReachScope reach{kUnitDocs};
  EXPECT_EQ(0.0, irs::detail::FoldShare(kDocs));
}

}  // namespace
