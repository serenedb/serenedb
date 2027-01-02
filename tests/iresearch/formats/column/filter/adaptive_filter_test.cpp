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

#include <vector>

#include "iresearch/formats/column/filter/adaptive_filter.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using Order = std::vector<duckdb::idx_t>;

constexpr duckdb::idx_t kChunksPerRowGroup =
  duckdb::DEFAULT_ROW_GROUP_SIZE / STANDARD_VECTOR_SIZE;

void Filter(duckdb::AdaptiveFilter& filter, const std::vector<double>& passing,
            duckdb::idx_t chunks) {
  for (; chunks != 0; --chunks) {
    double rows = STANDARD_VECTOR_SIZE;
    for (const auto index : filter.GetPermutation()) {
      const auto left = rows * passing[index];
      filter.Count(index, static_cast<duckdb::idx_t>(rows),
                   static_cast<duckdb::idx_t>(rows - left));
      rows = left;
    }
    filter.Adapt();
  }
}

struct Work {
  int64_t nanos;
  double passing;
  duckdb::idx_t answered = STANDARD_VECTOR_SIZE;
};

void Filter(duckdb::AdaptiveFilter& filter, const std::vector<Work>& work,
            duckdb::idx_t chunks) {
  for (; chunks != 0; --chunks) {
    filter.Adapt();
    duckdb::idx_t rows = STANDARD_VECTOR_SIZE;
    for (const auto index : Order{filter.GetPermutation()}) {
      const auto start = duckdb::TimePoint::ThreadNanos();
      while (duckdb::TimePoint::ThreadNanos() - start < work[index].nanos) {
      }
      const auto left = static_cast<duckdb::idx_t>(static_cast<double>(rows) *
                                                   work[index].passing);
      filter.Count(index, rows, rows - left,
                   std::max(rows, work[index].answered));
      rows = left;
    }
  }
}

}  // namespace

TEST(AdaptiveFilterTest, StartsWithTheCheapestFilter) {
  const duckdb::AdaptiveFilter filter{
    duckdb::FilterOrder::ByPrice({300, 5, 200})};
  EXPECT_EQ((Order{1, 2, 0}), filter.GetPermutation());
  EXPECT_FALSE(filter.WasMeasured());
}

TEST(AdaptiveFilterTest, TheFilterThatDecidesMoreRowsForItsPriceGoesFirst) {
  duckdb::AdaptiveFilter filter{duckdb::FilterOrder::ByPrice({10, 10, 10})};
  Filter(filter, {0.9, 1, 0.3}, kChunksPerRowGroup);
  EXPECT_EQ((Order{2, 0, 1}), filter.GetPermutation());
  EXPECT_TRUE(filter.WasMeasured());
}

TEST(AdaptiveFilterTest, ADearFilterStaysBehindACheapOneThatDecidesHalf) {
  duckdb::AdaptiveFilter filter{duckdb::FilterOrder::ByPrice({900, 10})};
  Filter(filter, {0.01, 0.5}, 100);
  EXPECT_EQ((Order{1, 0}), filter.GetPermutation());
}

TEST(AdaptiveFilterTest, TheOrderFollowsRowsThatChange) {
  duckdb::AdaptiveFilter filter{duckdb::FilterOrder::ByPrice({10, 10})};
  Filter(filter, {0, 1}, 100 * kChunksPerRowGroup);
  EXPECT_EQ((Order{0, 1}), filter.GetPermutation());
  Filter(filter, {1, 0}, 2 * kChunksPerRowGroup);
  EXPECT_EQ((Order{1, 0}), filter.GetPermutation());
}

TEST(AdaptiveFilterTest, AFilterThatNoRowReachesIsAskedAgainIfItIsMuchCheaper) {
  for (const auto& [price, order] :
       {std::pair<double, Order>{1, {0, 1}}, {9, {1, 0}}}) {
    duckdb::AdaptiveFilter filter{duckdb::FilterOrder::ByPrice({price, 10})};
    Filter(filter, {1, 0}, kChunksPerRowGroup);
    EXPECT_EQ((Order{1, 0}), filter.GetPermutation()) << price;
    Filter(filter, {0, 0}, 2 * kChunksPerRowGroup);
    EXPECT_EQ(order, filter.GetPermutation()) << price;
  }
}

TEST(AdaptiveFilterTest, RowsThatPassAskForMostTextsOfTheNextFilter) {
  for (const bool on_texts : {false, true}) {
    auto order = duckdb::FilterOrder::ByPrice({10, 12});
    order.positions = {7, 8};
    order.on_texts[1] = on_texts;
    duckdb::AdaptiveFilter filter{std::move(order)};
    Filter(filter, {0.1, 0}, kChunksPerRowGroup);
    EXPECT_EQ((on_texts ? Order{1, 0} : Order{0, 1}), filter.GetPermutation());
    EXPECT_TRUE(filter.Remap({8, 7}));
    Filter(filter, {0, 0.1}, kChunksPerRowGroup);
    EXPECT_EQ((on_texts ? Order{0, 1} : Order{1, 0}), filter.GetPermutation());
  }
}

TEST(AdaptiveFilterTest, RowsThatPassTogetherAskForFewerTexts) {
  for (const bool together : {false, true}) {
    auto order = duckdb::FilterOrder::ByPrice({10, 30});
    order.on_texts[1] = true;
    duckdb::AdaptiveFilter filter{std::move(order)};
    for (duckdb::idx_t i = 0; i < kChunksPerRowGroup; ++i) {
      Filter(filter, {together ? static_cast<double>(i % 2) : 0.5, 0}, 1);
    }
    EXPECT_EQ((together ? Order{0, 1} : Order{1, 0}), filter.GetPermutation());
  }
}

TEST(AdaptiveFilterTest, AFilterThatCanThrowSeesNoRowsItDidNotSeeBefore) {
  auto order = duckdb::FilterOrder::AsGiven({10, 10});
  order.can_throw = {false, true};
  order.reorder = duckdb::FilterReorder::SAFE;
  duckdb::AdaptiveFilter filter{std::move(order)};
  Filter(filter, {1, 0}, kChunksPerRowGroup);
  EXPECT_EQ((Order{0, 1}), filter.GetPermutation());
}

TEST(AdaptiveFilterTest, AFixedOrderStays) {
  auto order = duckdb::FilterOrder::AsGiven({100, 100});
  order.fixed = true;
  duckdb::AdaptiveFilter filter{std::move(order)};
  Filter(filter, {1, 0}, kChunksPerRowGroup);
  EXPECT_EQ((Order{0, 1}), filter.GetPermutation());
}

TEST(AdaptiveFilterTest, WhatWasCountedMovesWithTheFiltersOfTheNextFile) {
  auto order = duckdb::FilterOrder::ByPrice({10, 10, 10});
  order.positions = {7, 8, 9};
  duckdb::AdaptiveFilter filter{std::move(order)};
  Filter(filter, {1, 0.5, 0}, 4);
  EXPECT_EQ((Order{2, 1, 0}), filter.GetPermutation());
  EXPECT_TRUE(filter.Remap({9, 7, 8}));
  EXPECT_EQ((Order{0, 2, 1}), filter.GetPermutation());
  Filter(filter, {0, 1, 0.5}, 1);
  EXPECT_EQ((Order{0, 2, 1}), filter.GetPermutation());
}

TEST(AdaptiveFilterTest, ADearFilterIsMeasuredWhenItIsFirst) {
  for (const auto& [nanos, order] :
       {std::pair<int64_t, Order>{10000, {0, 1}}, {1000000, {1, 0}}}) {
    duckdb::AdaptiveFilter filter{duckdb::FilterOrder::ByPrice({200, 300})};
    EXPECT_EQ((Order{0, 1}), filter.GetPermutation());
    Filter(filter,
           std::vector<Work>{{.nanos = nanos, .passing = 0.1},
                             {.nanos = 0, .passing = 0.1}},
           8);
    EXPECT_EQ(order, filter.GetPermutation());
  }
}

TEST(AdaptiveFilterTest, ACheapFilterIsNotMeasured) {
  duckdb::AdaptiveFilter filter{duckdb::FilterOrder::ByPrice({10, 200})};
  Filter(filter,
         std::vector<Work>{{.nanos = 1000000, .passing = 0.1},
                           {.nanos = 0, .passing = 0.1}},
         8);
  EXPECT_EQ((Order{0, 1}), filter.GetPermutation());
}

TEST(AdaptiveFilterTest, AMeasuredPriceStays) {
  duckdb::AdaptiveFilter filter{duckdb::FilterOrder::ByPrice({200, 300})};
  for (const int64_t nanos : {10000, 1000000}) {
    Filter(filter,
           std::vector<Work>{{.nanos = nanos, .passing = 0.1},
                             {.nanos = 0, .passing = 0.1}},
           8);
    EXPECT_EQ((Order{0, 1}), filter.GetPermutation());
  }
}

TEST(AdaptiveFilterTest, EveryAnsweredBlockCountsForTheMeasuredPrice) {
  duckdb::AdaptiveFilter filter{duckdb::FilterOrder::ByPrice({200, 300})};
  for (const auto& [nanos, order] :
       {std::pair<int64_t, Order>{20000, {0, 1}}, {4000000, {1, 0}}}) {
    Filter(
      filter,
      std::vector<Work>{{.nanos = nanos, .passing = 0.1, .answered = 20000},
                        {.nanos = 0, .passing = 0.1}},
      1);
    filter.Adapt();
    EXPECT_EQ(order, filter.GetPermutation());
  }
}

TEST(AdaptiveFilterTest, AnswersForMoreRowsShareTheirPrice) {
  duckdb::AdaptiveFilter filter{duckdb::FilterOrder::ByPrice({200, 300})};
  Filter(
    filter,
    std::vector<Work>{{.nanos = 1000000, .passing = 0.1, .answered = 1000000},
                      {.nanos = 0, .passing = 0.1}},
    8);
  EXPECT_EQ((Order{0, 1}), filter.GetPermutation());
}

TEST(AdaptiveFilterTest, AKnownAnswerCostsALookup) {
  duckdb::AdaptiveFilter filter{duckdb::FilterOrder::ByPrice({50, 400})};
  Filter(filter, {0.5, 0.5}, 8);
  EXPECT_EQ((Order{0, 1}), filter.GetPermutation());
  filter.SetAnswersKnown(1, true);
  filter.Adapt();
  EXPECT_EQ((Order{1, 0}), filter.GetPermutation());
  filter.SetAnswersKnown(1, false);
  filter.Adapt();
  EXPECT_EQ((Order{0, 1}), filter.GetPermutation());
}
