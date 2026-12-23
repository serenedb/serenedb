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
#include <array>
#include <cstdint>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/query_result_stream.hpp>
#include <iresearch/planner/expression/bound_between_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <memory>
#include <numeric>
#include <utility>

namespace {

using duckdb::BoundBetweenExpression;
using duckdb::BoundConstantExpression;
using duckdb::BoundReferenceExpression;
using duckdb::ExpressionFilterState;
using duckdb::FlatVector;
using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::SelectionVector;
using duckdb::Value;
using duckdb::Vector;

TEST(TableFilterTest, BetweenUsesConstantBoundsOfTheColumnType) {
  duckdb::Connection con{irs::Runtime::Get().Db()};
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
      ExpressionFilterState state{*con.context, *expr};
      ASSERT_TRUE(state.fast_executor);
      SelectionVector selected;
      idx_t count = kCount;
      state.fast_executor->FilterSelection(selected, values, kCount, count);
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
  ExpressionFilterState state{*con.context, *null_bound};
  ASSERT_TRUE(state.fast_executor);
  SelectionVector selected;
  idx_t count = kCount;
  state.fast_executor->FilterSelection(selected, values, kCount, count);
  EXPECT_EQ(count, 0);

  const auto has_fast_executor = [&](const duckdb::Expression& expr) {
    return ExpressionFilterState{*con.context, expr}.fast_executor != nullptr;
  };
  EXPECT_FALSE(has_fast_executor(
    *between(Value::BIGINT(3), Value::INTEGER(7), true, true)));
  auto column_bound = BoundBetweenExpression::Create(
    std::make_unique<BoundReferenceExpression>(LogicalType::INTEGER, 0U),
    std::make_unique<BoundReferenceExpression>(LogicalType::INTEGER, 0U),
    std::make_unique<BoundConstantExpression>(Value::INTEGER(7)), true, true);
  EXPECT_FALSE(has_fast_executor(*column_bound));

  const auto list_bound = [](int32_t value) {
    return std::make_unique<BoundConstantExpression>(
      Value::LIST(LogicalType::INTEGER, {Value::INTEGER(value)}));
  };
  auto list = BoundBetweenExpression::Create(
    std::make_unique<BoundReferenceExpression>(
      LogicalType::LIST(LogicalType::INTEGER), 0U),
    list_bound(3), list_bound(7), true, true);
  EXPECT_FALSE(has_fast_executor(*list));
}

TEST(TableFilterTest,
     PrefixLookupStopsAtScanCountAndReturnsSelectionPositions) {
  constexpr idx_t kRows = STANDARD_VECTOR_SIZE;
  constexpr idx_t kCount = std::max<idx_t>(1, kRows / 64);
  constexpr idx_t kNull = kCount - 1;
  duckdb::Connection con{irs::Runtime::Get().Db()};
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

  std::iota(data, data + kRows, 0);
  FlatVector::SetNull(keys, kNull, true);
  SelectionVector reversed{kCount};
  for (idx_t i = 0; i < kCount; ++i) {
    reversed.set_index(i, kCount - i - 1);
  }
  // An append after scan initialization can leave more keys than the caller's
  // result buffer holds. Both lookups must respect the original scan count.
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

TEST(TableFilterTest, CrossProductReusesFlushedFilterChunks) {
  duckdb::Connection con{irs::Runtime::Get().Db()};
  con.Query("PRAGMA disable_optimizer")->ThrowIfError();
  // The embedded catalog is shared, but the filtered input belongs to this
  // connection.
  con.Query("CREATE TEMP TABLE test AS SELECT * FROM range(0, 2000000) tbl(i)")
    ->ThrowIfError();
  duckdb::QueryResultStream<> stream{
    con.Submit("SELECT * FROM (SELECT * FROM test WHERE i%1000=0) t1(i), "
               "(SELECT * FROM test WHERE i%1000=0) t2(j)")};
  idx_t count = 0;
  std::array<uint64_t, 2> sums{};
  while (auto chunk = stream.Fetch()) {
    ASSERT_EQ(chunk->ColumnCount(), sums.size());
    count += chunk->size();
    for (idx_t column = 0; column < sums.size(); ++column) {
      const auto values = chunk->data[column].Values<int64_t>();
      for (idx_t row = 0; row < chunk->size(); ++row) {
        ASSERT_TRUE(values[row].IsValid());
        sums[column] += values[row].GetValueUnsafe();
      }
    }
  }
  ASSERT_FALSE(stream.HasError()) << stream.GetError();
  EXPECT_EQ(count, 4000000);
  EXPECT_EQ(sums[0], 3998000000000ULL);
  EXPECT_EQ(sums[1], 3998000000000ULL);
}

}  // namespace
