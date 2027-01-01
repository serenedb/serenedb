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

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <random>
#include <span>
#include <stdexcept>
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
using irs::detail::FoldSplit;
using irs::detail::JointFold;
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
    return irs::detail::SumExtents(std::span{terms}, kSegment, kSegment);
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

TEST(SegmentFoldsTest, threads_join_when_each_reads_its_own_range) {
  const auto joins = [](size_t lists, uint32_t docs, double threads) {
    const auto terms = Lists(lists, docs, kSegment);
    SegmentFolds folds{1 / threads, threads};
    const FoldReachScope reach{{kUnitDocs, &folds}};
    return irs::detail::SharedFoldIsFaster(std::span{terms}, 1 / threads,
                                           kSegment);
  };
  for (const double threads : {2.0, 3.0, 4.0, 16.0}) {
    SCOPED_TRACE(threads);
    EXPECT_TRUE(joins(200, 28'000, threads));
    EXPECT_FALSE(joins(2, 200, threads));
  }
}

TEST(SegmentFoldsTest, a_row_is_asked_about_until_a_list_has_it) {
  const auto probe = [](size_t lists, uint32_t docs) {
    const auto terms = Lists(lists, docs, kSegment);
    return irs::detail::SumExtents(std::span{terms}, kSegment, kSegment).probe;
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
      segment, irs::kNoBoost, irs::ScoreMergeType::Sum);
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

class JointFoldTest : public testing::Test {
 protected:
  static constexpr uint32_t kThreads = 8;
  static constexpr irs::doc_id_t kAll = 3'000'000;
  static constexpr uint32_t kParts = 1'000;
  static constexpr uint32_t kShift = 18;
  static constexpr FoldSplit kSplit{
    .fillers = kThreads,
    .parts = kParts,
    .ranges = ((kAll - 1) >> kShift) + 1,
    .range_docs = 1 << kShift,
  };

  struct Term {
    bool is_marked;
  };

  static bool IsMarked(uint32_t part) { return part % 3 == 0; }

  template<typename Docs>
  static void ReadPart(uint32_t part, Docs& docs) {
    constexpr uint32_t kBlock = irs::doc_limits::kBlockSize;
    const auto at = static_cast<irs::doc_id_t>(part * 2'901);
    docs.Doc(at);
    docs.Run(at + 100, kBlock);
    irs::doc_id_t block[kBlock];
    for (uint32_t i = 0; i != kBlock; ++i) {
      block[i] = static_cast<irs::doc_id_t>((part + i * 11'700) % kAll);
    }
    if constexpr (requires { docs.template Docs<kBlock>(block, kBlock); }) {
      docs.template Docs<kBlock>(block, kBlock);
      docs.template Docs<std::dynamic_extent>(block, 3);
    } else {
      for (const auto doc : block) {
        docs.Doc(doc);
      }
    }
    const uint64_t words[]{uint64_t{1} << 63 | 1, 0, 0xF0F0};
    docs.Bitset(at + 639 - at % 64, words, 3, at + 1'000);
  }

  static void ReadRange(irs::doc_id_t begin, irs::doc_id_t end,
                        BitsetStorage& set) {
    for (auto doc = begin; doc < end; doc += 50'000) {
      irs::SetBit(set.Words()[doc / 64], doc % 64);
    }
  }

  static BitsetStorage Alone() {
    BitsetStorage set{kAll};
    irs::detail::OrBits bits{set.Words()};
    for (uint32_t part = 0; part != kParts; ++part) {
      ReadPart(part, bits);
    }
    for (uint32_t range = 0; range != kSplit.ranges; ++range) {
      const auto begin = static_cast<irs::doc_id_t>(range << kShift);
      ReadRange(begin, std::min(begin + (1 << kShift), kAll), set);
    }
    set.Trim();
    return set;
  }

  static void ExpectSame(const BitsetStorage& expected, const FoldPtr& set) {
    ASSERT_TRUE(set);
    ASSERT_EQ(expected.WordCount(), set->WordCount());
    EXPECT_TRUE(std::equal(
      expected.Words(), expected.Words() + expected.WordCount(), set->Words()));
    ASSERT_TRUE(set->FilledWindows());
  }

  template<typename Read>
  static std::vector<FoldPtr> Together(SegmentFolds& folds, Read&& read_part,
                                       std::atomic_int& failures,
                                       std::atomic_int& built_alone) {
    static constexpr int kTerms[4]{};
    std::vector<FoldPtr> sets(kThreads);
    std::vector<std::thread> plans;
    std::atomic_bool go{false};
    for (auto& set : sets) {
      plans.emplace_back([&] {
        go.wait(false);
        try {
          set = folds.GetTogether(
            {.terms = kTerms, .term_count = 4},
            [&](JointFold& fold) {
              fold.Join(kAll, kSplit, read_part, ReadRange);
            },
            [&] {
              ++built_alone;
              return BitsetStorage::Share(Alone(), /*finds_windows=*/true);
            });
        } catch (const std::runtime_error&) {
          ++failures;
        }
      });
    }
    go = true;
    go.notify_all();
    for (auto& plan : plans) {
      plan.join();
    }
    return sets;
  }
};

TEST_F(JointFoldTest, threads_build_one_set_together) {
  SegmentFolds folds{1.0 / kThreads, kThreads};
  std::atomic_int failures{0};
  std::atomic_int built_alone{0};
  const auto sets = Together(
    folds,
    [](uint32_t part, JointFold::Splitter& docs) { ReadPart(part, docs); },
    failures, built_alone);
  EXPECT_EQ(0, failures);
  EXPECT_EQ(0, built_alone);
  ExpectSame(Alone(), sets.front());
  for (const auto& set : sets) {
    EXPECT_EQ(sets.front(), set);
  }
}

TEST_F(JointFoldTest, marked_lists_get_a_set_of_their_own) {
  auto split = kSplit;
  split.has_marks = true;
  JointFold fold;
  std::vector<std::thread> threads;
  for (uint32_t i = 0; i != kThreads; ++i) {
    threads.emplace_back([&] {
      fold.Join(
        kAll, split,
        [](uint32_t part, JointFold::Splitter& docs) {
          docs.Begin(Term{IsMarked(part)});
          ReadPart(part, docs);
        },
        [](irs::doc_id_t begin, irs::doc_id_t end, BitsetStorage& set) {
          ReadRange(begin, end, *set.Marked());
        });
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  ASSERT_FALSE(fold.Failed());
  const auto set = fold.Publish();
  ExpectSame(Alone(), set);
  BitsetStorage marked{kAll};
  irs::detail::OrBits bits{marked.Words()};
  for (uint32_t part = 0; part != kParts; ++part) {
    if (IsMarked(part)) {
      ReadPart(part, bits);
    }
  }
  for (uint32_t range = 0; range != kSplit.ranges; ++range) {
    const auto begin = static_cast<irs::doc_id_t>(range << kShift);
    ReadRange(begin, std::min(begin + (1 << kShift), kAll), marked);
  }
  marked.Trim();
  ASSERT_TRUE(set->Marked());
  EXPECT_TRUE(std::equal(marked.Words(), marked.Words() + marked.WordCount(),
                         set->Marked()->Words()));
}

TEST_F(JointFoldTest, lists_in_one_place_are_taken_in_while_others_read) {
  static constexpr uint32_t kRuns = 16;
  static constexpr irs::doc_id_t kDocs = 2 << kShift;
  const FoldSplit split{
    .fillers = kThreads,
    .parts = 200,
    .ranges = 2,
    .range_docs = 1 << kShift,
  };
  const auto read_part = [](uint32_t part, auto& docs) {
    for (uint32_t run = 0; run != kRuns; ++run) {
      docs.Run(static_cast<irs::doc_id_t>((part * kRuns + run) * 80),
               irs::doc_limits::kBlockSize);
    }
  };
  JointFold fold;
  std::vector<std::thread> threads;
  for (uint32_t i = 0; i != kThreads; ++i) {
    threads.emplace_back([&] {
      fold.Join(kDocs, split, read_part,
                [](irs::doc_id_t, irs::doc_id_t, BitsetStorage&) {});
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  ASSERT_FALSE(fold.Failed());
  BitsetStorage expected{kDocs};
  irs::detail::OrBits bits{expected.Words()};
  for (uint32_t part = 0; part != split.parts; ++part) {
    read_part(part, bits);
  }
  expected.Trim();
  ExpectSame(expected, fold.Publish());
}

TEST_F(JointFoldTest, the_others_start_over_when_one_fails) {
  SegmentFolds folds{1.0 / kThreads, kThreads};
  std::atomic_int failures{0};
  std::atomic_int built_alone{0};
  const auto sets = Together(
    folds,
    [](uint32_t part, JointFold::Splitter& docs) {
      ReadPart(part, docs);
      if (part == kParts / 2) {
        throw std::runtime_error{"a list cannot be read"};
      }
    },
    failures, built_alone);
  EXPECT_EQ(1, failures);
  EXPECT_EQ(1, built_alone);
  const auto expected = Alone();
  for (const auto& set : sets) {
    if (set) {
      ExpectSame(expected, set);
    }
  }
}

TEST(SegmentFoldsTest, lists_are_split_between_the_threads_of_a_segment) {
  const auto split = [](size_t lists, uint32_t docs, double threads,
                        irs::doc_id_t segment = kSegment) {
    const auto terms = Lists(lists, docs, segment);
    return irs::detail::SplitFold(
      std::span<const irs::MultiTermState::Entry>{terms}, threads, segment);
  };
  EXPECT_EQ(0, split(10'000, 100, 1).ranges);
  EXPECT_EQ(0, split(100, 100, 16, 100'000).ranges);
  EXPECT_EQ(8, split(5'000, 72, 8.0).fillers);
  EXPECT_EQ(15, split(5'000, 72, 500).fillers);
  EXPECT_EQ(5, split(10'000, 72, 4.5).fillers);
  for (const double threads : {4.5, 16.0, 500.0}) {
    SCOPED_TRACE(threads);
    const auto many = split(10'000, 100, threads);
    EXPECT_EQ(0, many.long_lists);
    EXPECT_GE(many.parts, many.fillers);
    EXPECT_LE(many.parts, 10'000);
    EXPECT_GE(many.ranges, 8);
    EXPECT_LE(many.ranges, JointFold::kMostRanges);
    EXPECT_EQ(many.ranges - 1,
              (kSegment - 1) / static_cast<uint32_t>(many.range_docs));
    const auto few = split(10, 1'000'000, threads);
    EXPECT_EQ(10, few.long_lists);
    EXPECT_EQ(0, few.parts);
  }
  for (const double threads : {1.5, 2.0, 3.0, 16.0, 500.0}) {
    SCOPED_TRACE(threads);
    const auto each = split(100, 100, threads);
    EXPECT_EQ(0, each.parts);
    EXPECT_GE(each.ranges, 2);
    EXPECT_LE(each.ranges,
              std::min<double>(std::ceil(threads), JointFold::kMostRanges));
    ASSERT_EQ(each.ranges, each.begins.size());
    EXPECT_EQ(0, each.begins.front());
    for (size_t at = 0; at != each.ranges; ++at) {
      const auto end = at + 1 == each.ranges ? kSegment : each.begins[at + 1];
      EXPECT_EQ(0, each.begins[at] % irs::detail::kWindowDocs);
      EXPECT_NEAR(static_cast<double>(kSegment) / each.ranges,
                  end - each.begins[at], 0.05 * kSegment);
    }
  }
  EXPECT_EQ(0, split(10'000, 100, 4).parts);
  EXPECT_EQ(4, split(10'000, 100, 4).ranges);
}

TEST(SegmentFoldsTest, threads_share_lists_that_lie_close_to_each_other) {
  constexpr irs::doc_id_t kAll = 8'000'000;
  constexpr irs::doc_id_t kFrom = 7'000'000;
  constexpr irs::doc_id_t kStep = 200;
  std::vector<irs::MultiTermState::Entry> lists;
  for (irs::doc_id_t at = 0; at != 1'000; ++at) {
    lists.push_back({.cookie = {.docs_count = 150,
                                .first = kFrom + at * kStep,
                                .last = kFrom + (at + 1) * kStep - 1}});
  }
  const auto split = irs::detail::SplitFold(
    std::span<const irs::MultiTermState::Entry>{lists}, 4, kAll);
  ASSERT_EQ(4, split.ranges);
  std::array<size_t, 4> own{};
  for (const auto& list : lists) {
    const auto next = absl::c_upper_bound(split.begins, list.cookie.first);
    ++own[next - split.begins.begin() - 1];
  }
  EXPECT_LE(*absl::c_max_element(own), 400);
}

TEST(SegmentFoldsTest, ranges_keep_what_is_theirs_of_a_list) {
  constexpr irs::doc_id_t kAll = 1'000'000;
  constexpr irs::doc_id_t kRange = 3 * irs::detail::kWindowDocs;
  const auto read = [](auto& sink) {
    std::mt19937_64 random{17};
    std::vector<irs::doc_id_t> docs;
    std::array<uint64_t, 4> words;
    for (uint32_t i = 0; i != 20'000; ++i) {
      const auto prev = static_cast<irs::doc_id_t>(random() % (kAll - 1'000));
      const auto len = static_cast<uint32_t>(1 + random() % 128);
      switch (i % 4) {
        case 0:
          sink.Doc(prev + 1);
          break;
        case 1:
          sink.Run(prev, len);
          break;
        case 2:
          docs.clear();
          for (auto doc = prev; docs.size() != len;) {
            doc += static_cast<irs::doc_id_t>(1 + random() % 7);
            docs.push_back(doc);
          }
          if constexpr (requires {
                          sink.template Docs<std::dynamic_extent>(docs.data(),
                                                                  len);
                        }) {
            sink.template Docs<std::dynamic_extent>(docs.data(), len);
          } else {
            for (const auto doc : docs) {
              sink.Doc(doc);
            }
          }
          break;
        default:
          absl::c_generate(words, [&] { return random() & random(); });
          sink.Bitset(prev,
                      reinterpret_cast<const irs::UnalignedWord*>(words.data()),
                      words.size(), 0);
      }
    }
  };
  BitsetStorage whole{kAll};
  irs::detail::OrBits bits{whole.Words()};
  read(bits);
  BitsetStorage ranges{kAll};
  for (irs::doc_id_t begin = 0; begin < kAll; begin += kRange) {
    irs::detail::OrBitsWithin within{ranges, begin,
                                     std::min(begin + kRange, kAll)};
    read(within);
  }
  whole.Trim();
  ranges.Trim();
  EXPECT_TRUE(std::equal(whole.Words(), whole.Words() + whole.WordCount(),
                         ranges.Words()));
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
