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

#include <functional>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/formats/column/filter/adaptive_filter.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::idx_t;

constexpr idx_t kRows = 1000;
constexpr idx_t kLook = 20;
constexpr int64_t kInterruption = 1'000'000'000;

int64_t gPreemptions = 0;

struct Filter {
  int64_t ticks_per_row = 1;
  double passes = 1;
  std::optional<idx_t> price;
  std::function<double(const std::vector<idx_t>& earlier)> passes_after = {};
  double fetched_per_row = 0;
  int64_t waits_per_window = 0;
};

class AdaptiveFilterTest : public ::testing::Test {
 protected:
  void Start(std::vector<Filter> filters, duckdb::FilterOrder order) {
    _filters = std::move(filters);
    for (idx_t i = 0; i < _filters.size(); ++i) {
      order.prices[i] = _filters[i].price;
    }
    _filter.emplace(std::move(order), [] { return gPreemptions; });
  }

  void Start(std::vector<Filter> filters) {
    auto order = duckdb::FilterOrder::AsGiven(filters.size());
    Start(std::move(filters), std::move(order));
  }

  void Interrupt() {
    ++gPreemptions;
    _filter->Count(0, {.ticks = kInterruption});
  }

  void Run(idx_t windows) {
    for (idx_t w = 0; w < windows; ++w) {
      const auto permutation = _filter->GetPermutation();
      std::vector<idx_t> earlier;
      double rows = kRows;
      for (idx_t place = 0; place < permutation.size() && rows >= 1; ++place) {
        const auto& filter = _filters[permutation[place]];
        const auto left = rows * (filter.passes_after && !earlier.empty()
                                    ? filter.passes_after(earlier)
                                    : filter.passes);
        _filter->Count(
          place,
          {.ticks = static_cast<int64_t>(rows) * filter.ticks_per_row,
           .rows = static_cast<idx_t>(rows),
           .dropped = static_cast<idx_t>(rows - left),
           .fetched = static_cast<idx_t>(rows * filter.fetched_per_row)});
        _filter->CountWait(filter.waits_per_window);
        earlier.push_back(permutation[place]);
        rows = left;
      }
      _filter->EndFilter({});
    }
  }

  std::vector<idx_t> Order() const { return _filter->GetPermutation(); }

  std::vector<Filter> _filters;
  std::optional<duckdb::AdaptiveFilter> _filter;
};

using Places = std::vector<idx_t>;

}  // namespace

TEST_F(AdaptiveFilterTest, TheCheaperWayToDropARowGoesFirst) {
  Start({{.ticks_per_row = 10, .passes = 0.5},
         {.ticks_per_row = 5, .passes = 0.9},
         {.ticks_per_row = 10, .passes = 0.1}});
  Run(2 * kLook);
  EXPECT_EQ(Places({2, 0, 1}), Order());
  Run(1000 * kLook);
  EXPECT_EQ(Places({2, 0, 1}), Order());
}

TEST_F(AdaptiveFilterTest, FiltersOfTheSamePriceKeepTheirOrder) {
  Start({{.passes = 0.5}, {.passes = 0.45}});
  idx_t in_front = 0;
  for (idx_t w = 0; w < 1000 * kLook; ++w) {
    Run(1);
    in_front += Order() == Places({0, 1});
  }
  EXPECT_LT(970 * kLook, in_front);
  EXPECT_EQ(Places({0, 1}), Order());
}

TEST_F(AdaptiveFilterTest, NewDataIsLookedAtDuringThePause) {
  Start({{.passes = 0.5}, {.passes = 0.45}});
  Run(3 * kLook);
  _filters[1].passes = 0.01;
  Run(1);
  EXPECT_EQ(Places({0, 1}), Order());
  _filter->LookAtNewData();
  Run(kLook);
  EXPECT_EQ(Places({1, 0}), Order());
  Run(kLook);
  EXPECT_EQ(Places({1, 0}), Order());
}

TEST_F(AdaptiveFilterTest, ManySmallSegmentsDontMeanManyTurns) {
  Start({{.passes = 0.5}, {.passes = 0.45}});
  idx_t in_front = 0;
  idx_t last_turn = 0;
  for (idx_t w = 0; w < 1000 * kLook; ++w) {
    if (w % (kLook / 2) == 0) {
      _filter->LookAtNewData();
    }
    Run(1);
    if (Order() == Places({0, 1})) {
      ++in_front;
    } else {
      last_turn = w;
    }
  }
  EXPECT_LT(970 * kLook, in_front);
  EXPECT_LT(100 * kLook, last_turn);
}

TEST_F(AdaptiveFilterTest, AnInterruptedLookIsRepeatedOnce) {
  Start({{.ticks_per_row = 10, .passes = 0.5}, {.passes = 0.5}});
  Run(kLook / 2);
  Interrupt();
  Run(kLook / 2);
  EXPECT_EQ(Places({0, 1}), Order());
  Run(kLook / 2);
  ++gPreemptions;
  Run(kLook / 2);
  EXPECT_EQ(Places({1, 0}), Order());
  ++gPreemptions;
  Run(kLook);
  EXPECT_EQ(Places({1, 0}), Order());
}

TEST_F(AdaptiveFilterTest, AnInterruptedTryIsTakenBackAndRepeated) {
  Start({{.ticks_per_row = 10, .passes = 0.5}, {.passes = 0.5}});
  Run(kLook);
  EXPECT_EQ(Places({1, 0}), Order());
  Interrupt();
  Run(1);
  EXPECT_EQ(Places({0, 1}), Order());
  Run(2 * kLook);
  EXPECT_EQ(Places({1, 0}), Order());
}

TEST_F(AdaptiveFilterTest, TheFilterThatFetchesLessGoesFirst) {
  Start({{.ticks_per_row = 10,
          .passes = 0.001,
          .fetched_per_row = 100,
          .waits_per_window = 1'000'000},
         {.ticks_per_row = 10,
          .passes = 0.001,
          .fetched_per_row = 5,
          .waits_per_window = 1'000'000}});
  Run(2 * kLook);
  EXPECT_EQ(Order(), (Places{1, 0}));
  Run(kLook);
  EXPECT_EQ(Order(), (Places{1, 0}));
}

TEST_F(AdaptiveFilterTest, BytesThatCostNoWaitingDontDecide) {
  Start({{.ticks_per_row = 10, .passes = 0.001, .fetched_per_row = 100},
         {.ticks_per_row = 100, .passes = 0.001, .fetched_per_row = 5}});
  Run(4 * kLook);
  EXPECT_EQ(Order(), (Places{0, 1}));
}

TEST_F(AdaptiveFilterTest, AFilterThatNoRowReachesGetsATurnInFront) {
  Start({{.ticks_per_row = 10, .passes = 0}, {.passes = 0}});
  Run(2 * kLook);
  EXPECT_EQ(Places({1, 0}), Order());
}

TEST_F(AdaptiveFilterTest, AFilterThatAnotherOneImpliesGetsATurnInFront) {
  Start({{.ticks_per_row = 100, .passes = 0.01},
         {.passes = 0.02, .passes_after = [](const auto&) { return 1.0; }}});
  Run(2 * kLook);
  EXPECT_EQ(Places({1, 0}), Order());
}

TEST_F(AdaptiveFilterTest, ATurnWithoutEvidenceHasToBeTwiceAsFast) {
  for (const auto& [ticks, first] : {std::pair{4, 1}, std::pair{6, 0}}) {
    Start({{.ticks_per_row = 10, .passes = 0},
           {.ticks_per_row = ticks, .passes = 0}});
    Run(2 * kLook);
    EXPECT_EQ(first, Order().front()) << ticks;
  }
}

TEST_F(AdaptiveFilterTest, ATurnEndsAsSoonAsItCannotWin) {
  Start({{.passes = 0}, {.ticks_per_row = 1000, .passes = 0}});
  Run(kLook);
  EXPECT_EQ(Places({1, 0}), Order());
  Run(1);
  EXPECT_EQ(Places({0, 1}), Order());
}

TEST_F(AdaptiveFilterTest, FiltersWithAPriceAreCountedAndNotTimed) {
  Start({{.passes = 0.9, .price = 14}, {.passes = 0.1, .price = 14}});
  EXPECT_TRUE(_filter->BeginFilter().looks);
  EXPECT_EQ(0, _filter->BeginFilter().since);
  Run(kLook);
  EXPECT_EQ(Places({1, 0}), Order());
}

TEST_F(AdaptiveFilterTest, OneFilterWithoutAPriceIsEnoughToMeasureAll) {
  Start({{.ticks_per_row = 40, .passes = 0.2, .price = 14},
         {.ticks_per_row = 15, .passes = 0.1}});
  EXPECT_NE(0, _filter->BeginFilter().since);
  Run(2 * kLook);
  EXPECT_EQ(Places({1, 0}), Order());
}

TEST_F(AdaptiveFilterTest, LooksGetRarer) {
  Start({{.ticks_per_row = 10, .passes = 0.5}, {.passes = 0.5}});
  idx_t looks = 0;
  for (idx_t w = 0; w < 5000 * kLook; ++w) {
    looks += _filter->BeginFilter().looks;
    Run(1);
  }
  EXPECT_LT(looks, 40 * kLook);
}

TEST_F(AdaptiveFilterTest, AFilterThatCanFailStaysBehind) {
  for (const auto reorder :
       {duckdb::FilterReorder::SAFE, duckdb::FilterReorder::FAST}) {
    auto order = duckdb::FilterOrder::AsGiven(2);
    order.can_throw = {false, true};
    order.reorder = reorder;
    Start({{.ticks_per_row = 10, .passes = 0.5}, {.passes = 0.5}},
          std::move(order));
    Run(100 * kLook);
    EXPECT_EQ(Places({0, 1}), Order());
  }
}

TEST_F(AdaptiveFilterTest, TheNextFileStartsWithTheOrderOfTheLastOne) {
  auto order = duckdb::FilterOrder::AsGiven(3);
  order.positions = {5, 7, 9};
  Start({{.ticks_per_row = 100, .passes = 0.5},
         {.ticks_per_row = 10, .passes = 0.5},
         {.passes = 0.5}},
        std::move(order));
  Run(100 * kLook);
  EXPECT_EQ(Places({2, 1, 0}), Order());
  EXPECT_TRUE(_filter->Remap({9, 5, 7}));
  EXPECT_EQ(Places({0, 2, 1}), Order());
  EXPECT_FALSE(_filter->Remap({9, 5, 8}));
}
