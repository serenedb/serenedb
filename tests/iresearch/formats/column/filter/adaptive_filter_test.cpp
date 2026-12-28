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

#include "iresearch/formats/column/filter/adaptive_filter.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

class AdaptiveFilterTrial : public ::testing::Test {
 protected:
  AdaptiveFilterTrial() : _filter{duckdb::FilterOrder::AsGiven(2)} {
    for (int i = 0; i < 25; ++i) {
      _filter.AdaptRuntimeStatistics(1);
    }
  }

  duckdb::idx_t First() const { return _filter.GetPermutation()[0]; }

  duckdb::AdaptiveFilter _filter;
};

}  // namespace

TEST_F(AdaptiveFilterTrial, WarmupEndsWithTheGuaranteedSwap) {
  EXPECT_EQ(1, First());
}

TEST_F(AdaptiveFilterTrial, OneExpensiveChunkExhaustsTheTrialBudget) {
  _filter.AdaptRuntimeStatistics(11);
  EXPECT_EQ(0, First());
}

TEST_F(AdaptiveFilterTrial, SeveralChunksExhaustTheTrialBudget) {
  _filter.AdaptRuntimeStatistics(6);
  EXPECT_EQ(1, First());
  _filter.AdaptRuntimeStatistics(4);
  EXPECT_EQ(0, First());
}

TEST_F(AdaptiveFilterTrial, AnInitiallySlowerTrialCanStillImproveOverall) {
  _filter.AdaptRuntimeStatistics(2);
  for (int i = 0; i < 9; ++i) {
    _filter.AdaptRuntimeStatistics(0.5);
  }
  EXPECT_EQ(1, First());
}

TEST_F(AdaptiveFilterTrial, ATieIsRejectedOnlyWhenItsBudgetIsExhausted) {
  for (int i = 0; i < 9; ++i) {
    _filter.AdaptRuntimeStatistics(1);
    EXPECT_EQ(1, First());
  }
  _filter.AdaptRuntimeStatistics(1);
  EXPECT_EQ(0, First());
}
