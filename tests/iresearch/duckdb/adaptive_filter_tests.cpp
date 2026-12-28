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

#include <iresearch/execution/adaptive_filter.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <memory>

#include "tests_shared.hpp"

namespace {

class AdaptiveFilterTrial : public ::testing::Test {
 protected:
  AdaptiveFilterTrial()
    : _expression{duckdb::ExpressionType::CONJUNCTION_AND,
                  std::make_unique<duckdb::BoundReferenceExpression>(
                    duckdb::LogicalType::BOOLEAN, 0),
                  std::make_unique<duckdb::BoundReferenceExpression>(
                    duckdb::LogicalType::BOOLEAN, 1)},
      _filter{_expression, duckdb::FilterReorder::ALWAYS} {
    for (int i = 0; i < 25; ++i) {
      _filter.AdaptRuntimeStatistics(1);
    }
  }

  duckdb::idx_t First() const { return _filter.GetPermutation()[0]; }

  duckdb::BoundConjunctionExpression _expression;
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

class OptionalFilterTest : public ::testing::Test {
 protected:
  static constexpr duckdb::idx_t kRows = 2048;

  size_t CountTrials(size_t vectors, duckdb::idx_t accepted) {
    size_t trials = 0;
    for (size_t i = 0; i != vectors; ++i) {
      if (!_stats.IsActive()) {
        _stats.FilterChanged();
      }
      if (_stats.IsActive()) {
        ++trials;
        _stats.Update(accepted, kRows);
      } else {
        _stats.Update(0, 0);
      }
    }
    return trials;
  }

  duckdb::SelectivityOptionalFilterState::SelectivityStats _stats{1, 0.5F};
};

TEST_F(OptionalFilterTest,
       AFilterThatChangesButDropsNothingIsTriedLessAndLess) {
  EXPECT_EQ(4, CountTrials(4, kRows));
  const size_t useless = CountTrials(100, kRows);
  EXPECT_GE(useless, 10);
  EXPECT_LE(useless, 30);
  CountTrials(5, kRows / 10);
  EXPECT_EQ(50, CountTrials(50, kRows / 10));
}

TEST_F(OptionalFilterTest, AFilterThatStoppedChangingIsTriedSoon) {
  CountTrials(5000, kRows);
  size_t waited = 0;
  while (!_stats.IsActive()) {
    _stats.Update(0, 0);
    ASSERT_LE(++waited, 100);
  }
}
