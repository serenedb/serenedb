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

#include <algorithm>
#include <cstdint>
#include <memory>
#include <numeric>
#include <utility>

#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/runtime/filter_reorder.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/state.hpp"
#include "server/session/connection.hpp"

namespace {

using duckdb::BoundBetweenExpression;
using duckdb::BoundConstantExpression;
using duckdb::BoundReferenceExpression;
using duckdb::FilterReorder;
using duckdb::FlatVector;
using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::SelectionVector;
using duckdb::TryCreateFilterExecutor;
using duckdb::Value;
using duckdb::Vector;

TEST(TableFilterTest, BetweenUsesConstantBoundsOfTheColumnType) {
  constexpr idx_t kCount = 10;
  constexpr idx_t kNull = 5;
  Vector values{LogicalType::INTEGER, kCount};
  auto* data = FlatVector::GetDataMutable<int32_t>(values);
  std::iota(data, data + kCount, 0);
  FlatVector::SetSize(values, kCount);
  FlatVector::SetNull(values, kNull, true);

  const auto between = [](Value lower, Value upper, bool left, bool right) {
    return BoundBetweenExpression::Create(
      std::make_unique<BoundReferenceExpression>(LogicalType::INTEGER, 0U),
      std::make_unique<BoundConstantExpression>(std::move(lower)),
      std::make_unique<BoundConstantExpression>(std::move(upper)), left, right);
  };
  for (const bool left : {true, false}) {
    for (const bool right : {true, false}) {
      SCOPED_TRACE(left);
      SCOPED_TRACE(right);
      auto expr = between(Value::INTEGER(3), Value::INTEGER(7), left, right);
      auto executor = TryCreateFilterExecutor(*expr, FilterReorder::NEVER);
      ASSERT_TRUE(executor);
      SelectionVector selected;
      idx_t count = kCount;
      executor->FilterSelection(selected, values, kCount, count);
      idx_t expected = 0;
      for (idx_t row = left ? 3 : 4; row <= (right ? 7 : 6); ++row) {
        if (row != kNull) {
          ASSERT_LT(expected, count);
          EXPECT_EQ(selected.get_index(expected), row);
          ++expected;
        }
      }
      EXPECT_EQ(count, expected);
    }
  }

  auto null_bound =
    between(Value::INTEGER(3), Value{LogicalType::INTEGER}, true, true);
  auto executor = TryCreateFilterExecutor(*null_bound, FilterReorder::NEVER);
  ASSERT_TRUE(executor);
  SelectionVector selected;
  idx_t count = kCount;
  executor->FilterSelection(selected, values, kCount, count);
  EXPECT_EQ(count, 0);

  auto wider_bound = between(Value::BIGINT(3), Value::INTEGER(7), true, true);
  EXPECT_FALSE(TryCreateFilterExecutor(*wider_bound, FilterReorder::NEVER));
  auto column_bound = BoundBetweenExpression::Create(
    std::make_unique<BoundReferenceExpression>(LogicalType::INTEGER, 0U),
    std::make_unique<BoundReferenceExpression>(LogicalType::INTEGER, 0U),
    std::make_unique<BoundConstantExpression>(Value::INTEGER(7)), true, true);
  EXPECT_FALSE(TryCreateFilterExecutor(*column_bound, FilterReorder::NEVER));

  const auto list_bound = [](int32_t value) {
    return std::make_unique<BoundConstantExpression>(
      Value::LIST(LogicalType::INTEGER, {Value::INTEGER(value)}));
  };
  auto list = BoundBetweenExpression::Create(
    std::make_unique<BoundReferenceExpression>(
      LogicalType::LIST(LogicalType::INTEGER), 0U),
    list_bound(3), list_bound(7), true, true);
  EXPECT_FALSE(TryCreateFilterExecutor(*list, FilterReorder::NEVER));
}

TEST(TableFilterTest,
     PrefixLookupStopsAtScanCountAndReturnsSelectionPositions) {
  constexpr idx_t kRows = STANDARD_VECTOR_SIZE;
  constexpr idx_t kCount = std::max<idx_t>(1, kRows / 64);
  constexpr idx_t kNull = kCount - 1;
  duckdb::Connection con;
  auto& context = *con.context;
  Vector keys{LogicalType::BIGINT, kRows};
  auto* data = FlatVector::GetDataMutable<int64_t>(keys);
  FlatVector::SetSize(keys, kRows);
  for (idx_t i = 0; i < kRows; ++i) {
    data[i] = 2 * i + 1;
  }
  auto filter =
    duckdb::PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::BIGINT);
  filter->Initialize(context, kRows, Value::BIGINT(1),
                     Value::BIGINT(2 * kRows - 1), 1ULL << 26);
  auto state = filter->InitializeBuildState(context);
  filter->InsertKeys(keys, *state);
  filter->MergeBuildState(std::move(state));
  filter->EnsurePublished();

  std::iota(data, data + kRows, 0);
  FlatVector::SetNull(keys, kNull, true);
  SelectionVector reversed{kCount};
  for (idx_t i = 0; i < kCount; ++i) {
    reversed.set_index(i, kCount - i - 1);
  }
  for (const bool reverse : {false, true}) {
    SCOPED_TRACE(reverse);
    SelectionVector result{kCount};
    const auto found =
      filter->LookupKeys(keys, reverse ? &reversed : nullptr, result, kCount);
    idx_t expected = 0;
    for (idx_t i = 0; i < kCount; ++i) {
      const auto row = reverse ? kCount - i - 1 : i;
      if (row % 2 == 1 && row != kNull) {
        ASSERT_LT(expected, found);
        EXPECT_EQ(result.get_index(expected), i);
        ++expected;
      }
    }
    EXPECT_EQ(found, expected);
  }
}

}  // namespace
