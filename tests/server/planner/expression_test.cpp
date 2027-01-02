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

#include <cstddef>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/window_function.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/result_modifier.hpp"

namespace {

using ExpressionPtr = std::unique_ptr<duckdb::Expression>;

ExpressionPtr Constant() {
  return std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value::BOOLEAN(true));
}

ExpressionPtr Column() {
  return std::make_unique<duckdb::BoundReferenceExpression>(
    duckdb::LogicalType::BOOLEAN, 0);
}

ExpressionPtr Both(duckdb::ExpressionType type, ExpressionPtr left,
                   ExpressionPtr right) {
  std::vector<ExpressionPtr> children;
  children.push_back(std::move(left));
  children.push_back(std::move(right));
  return duckdb::BoundConjunctionExpression::Create(type, std::move(children));
}

ExpressionPtr LevelsAbove(ExpressionPtr innermost, size_t levels) {
  for (size_t level = 0; level < levels; ++level) {
    innermost = Both(level % 2 == 0 ? duckdb::ExpressionType::CONJUNCTION_AND
                                    : duckdb::ExpressionType::CONJUNCTION_OR,
                     std::move(innermost), Constant());
  }
  return innermost;
}

TEST(ExpressionTest, OnlyExpressionsWithoutColumnsAreFoldable) {
  EXPECT_TRUE(Constant()->IsFoldable());
  EXPECT_FALSE(Column()->IsFoldable());
  for (const size_t levels : {1, 2, 40}) {
    EXPECT_TRUE(LevelsAbove(Constant(), levels)->IsFoldable()) << levels;
    EXPECT_FALSE(LevelsAbove(Column(), levels)->IsFoldable()) << levels;
  }
}

TEST(ExpressionTest, AskingWhetherADeepExpressionIsFoldableStaysNearItsTop) {
  constexpr size_t kLevels = 200'000;
  const auto deep =
    Both(duckdb::ExpressionType::CONJUNCTION_AND,
         LevelsAbove(Constant(), kLevels), LevelsAbove(Column(), 3));
  EXPECT_FALSE(deep->IsFoldable());
}

TEST(ExpressionTest, ACopyOfAWindowKeepsTheStatisticsOfItsKeys) {
  const auto stats = [] {
    return duckdb::BaseStatistics::FromConstant(duckdb::Value::BOOLEAN(true))
      .ToUnique();
  };
  const auto key = [&] {
    return duckdb::BoundOrderByNode{duckdb::OrderType::ASCENDING,
                                    duckdb::OrderByNullType::NULLS_LAST,
                                    Column(), stats()};
  };
  duckdb::BoundWindowExpression window{duckdb::LogicalType::BIGINT, nullptr,
                                       nullptr, nullptr};
  window.PartitionsMutable().push_back(Column());
  window.PartitionsStatsMutable().push_back(stats());
  window.OrderByMutable().push_back(key());
  window.ArgOrdersMutable().push_back(key());
  window.ExprStatsMutable().push_back(nullptr);
  window.ExprStatsMutable().push_back(stats());

  const auto expression = window.Copy();
  const auto& copy =
    irs::utils::downCast<duckdb::BoundWindowExpression>(*expression);
  ASSERT_EQ(copy.PartitionsStats().size(), 1);
  EXPECT_NE(copy.PartitionsStats()[0], nullptr);
  ASSERT_EQ(copy.OrderBy().size(), 1);
  EXPECT_NE(copy.OrderBy()[0].stats, nullptr);
  ASSERT_EQ(copy.ArgOrders().size(), 1);
  EXPECT_NE(copy.ArgOrders()[0].stats, nullptr);
  ASSERT_EQ(copy.ExprStats().size(), 2);
  EXPECT_EQ(copy.ExprStats()[0], nullptr);
  EXPECT_NE(copy.ExprStats()[1], nullptr);
}

}  // namespace
