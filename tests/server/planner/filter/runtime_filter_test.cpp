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
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/runtime/filter_reorder.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/size.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/compile_zonemap.hpp"
#include "server/planner/filter/state.hpp"
#include "server/session/connection.hpp"

namespace {

using duckdb::Expression;
using duckdb::FilterPropagateResult;
using duckdb::FlatVector;
using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::SelectionVector;
using duckdb::Value;
using duckdb::Vector;

constexpr idx_t kRows = STANDARD_VECTOR_SIZE;
constexpr int64_t kStep = 3;
constexpr int64_t kLastKey = kStep * (static_cast<int64_t>(kRows) - 1);

using Rows = std::array<bool, kRows>;

struct NamedInput {
  const char* name;
  Vector values;
};

SelectionVector EveryRow(idx_t every, idx_t& offered) {
  SelectionVector selection{kRows};
  offered = 0;
  for (idx_t row = 0; row < kRows; row += every) {
    selection.set_index(offered++, row);
  }
  return selection;
}

void ExpectRows(const SelectionVector& selected, idx_t count, const Rows& keeps,
                idx_t every, bool kept = true) {
  idx_t next = 0;
  for (idx_t row = 0; row < kRows; row += every) {
    if (keeps[row] == kept) {
      ASSERT_LT(next, count) << row;
      ASSERT_EQ(selected.get_index(next), row);
      ++next;
    }
  }
  ASSERT_EQ(next, count);
}

class RuntimeFilterTest : public ::testing::TestWithParam<bool> {
 protected:
  RuntimeFilterTest() {
    Vector keys{LogicalType::BIGINT, kRows};
    auto* data = FlatVector::GetDataMutable<int64_t>(keys);
    for (idx_t i = 0; i < kRows; ++i) {
      data[i] = static_cast<int64_t>(i) * kStep;
    }
    FlatVector::SetSize(keys, kRows);

    Vector hashes{LogicalType::HASH, kRows};
    duckdb::VectorOperations::Hash(keys, hashes, kRows);
    auto bloom = std::make_shared<duckdb::BloomFilter>();
    bloom->Initialize(_context, kRows);
    bloom->InsertHashes(hashes);
    bloom->Seal(_context);
    bloom->EnsurePublished();
    _bloom = std::move(bloom);

    _prefix_range =
      duckdb::PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::BIGINT);
    _prefix_range->Initialize(_context, kRows, Value::BIGINT(0),
                              Value::BIGINT(kLastKey), 1ULL << 26);
    auto state = _prefix_range->InitializeBuildState(_context);
    _prefix_range->InsertKeys(keys, *state);
    _prefix_range->MergeBuildState(std::move(state));
    _prefix_range->EnsurePublished();
  }

  bool IsBloom() const { return GetParam(); }

  std::unique_ptr<Expression> Filter(bool drops_nulls,
                                     idx_t vectors_to_check = 0) const {
    std::vector<std::unique_ptr<Expression>> column;
    column.push_back(std::make_unique<duckdb::BoundReferenceExpression>(
      LogicalType::BIGINT, 0));
    if (IsBloom()) {
      return std::make_unique<duckdb::BoundFunctionExpression>(
        duckdb::BoundScalarFunction{
          duckdb::BloomFilterScalarFun::GetFunction(LogicalType::BIGINT)},
        std::move(column),
        std::make_unique<duckdb::BloomFilterFunctionData>(
          _bloom, drops_nulls, "key", LogicalType::BIGINT, 0.5F,
          vectors_to_check));
    }
    return std::make_unique<duckdb::BoundFunctionExpression>(
      duckdb::BoundScalarFunction{
        duckdb::PrefixRangeScalarFun::GetFunction(LogicalType::BIGINT)},
      std::move(column),
      std::make_unique<duckdb::PrefixRangeFunctionData>(
        _prefix_range.get(), drops_nulls, "key", LogicalType::BIGINT, 0.5F,
        vectors_to_check));
  }

  bool Finds(const Value& value) const {
    if (IsBloom()) {
      Vector key{value, duckdb::count_t{1}};
      Vector hash{LogicalType::HASH, 1};
      duckdb::VectorOperations::Hash(key, hash, 1);
      return _bloom->GetReadView().LookupOne(
        *duckdb::ConstantVector::GetData<duckdb::hash_t>(hash));
    }
    if (value.IsNull()) {
      return false;
    }
    const auto key = value.GetValue<int64_t>();
    return key >= 0 && key <= kLastKey && key % kStep == 0;
  }

  Rows Kept(const Vector& values, bool drops_nulls) const {
    Rows kept;
    for (idx_t row = 0; row < kRows; ++row) {
      const auto value = values.GetValue(row);
      kept[row] = Finds(value) || (value.IsNull() && !drops_nulls);
    }
    return kept;
  }

  static std::vector<NamedInput> Inputs() {
    const auto flat = [](idx_t null_every) {
      Vector values{LogicalType::BIGINT, kRows};
      for (idx_t row = 0; row < kRows; ++row) {
        values.SetValue(row, null_every != 0 && row % null_every == 0
                               ? Value{LogicalType::BIGINT}
                               : Value::BIGINT(static_cast<int64_t>(row)));
      }
      FlatVector::SetSize(values, kRows);
      return values;
    };
    const auto sliced = [&](idx_t null_every) {
      SelectionVector reversed{kRows};
      for (idx_t row = 0; row < kRows; ++row) {
        reversed.set_index(row, kRows - 1 - row);
      }
      return Vector{flat(null_every), reversed, kRows};
    };
    const auto constant = [](Value value) {
      return Vector{value, duckdb::count_t{kRows}};
    };
    std::vector<NamedInput> inputs;
    inputs.push_back({"flat", flat(0)});
    inputs.push_back({"flat with NULLs", flat(5)});
    inputs.push_back({"only NULLs", flat(1)});
    inputs.push_back({"dictionary", sliced(0)});
    inputs.push_back({"dictionary with NULLs", sliced(5)});
    inputs.push_back({"constant key", constant(Value::BIGINT(kStep))});
    inputs.push_back({"constant other", constant(Value::BIGINT(-1))});
    inputs.push_back({"constant NULL", constant(Value{LogicalType::BIGINT})});
    return inputs;
  }

  duckdb::Connection _connection;
  duckdb::ClientContext& _context = *_connection.context;
  std::shared_ptr<const duckdb::BloomFilter> _bloom;
  std::unique_ptr<duckdb::PrefixRangeFilter> _prefix_range;
};

TEST_P(RuntimeFilterTest, ScansAndExpressionsKeepTheSameRows) {
  for (auto& input : Inputs()) {
    for (const bool drops_nulls : {true, false}) {
      const auto keeps = Kept(input.values, drops_nulls);
      const auto filter = Filter(drops_nulls);
      for (const idx_t every : {1, 3}) {
        SCOPED_TRACE(absl::StrCat(input.name, ", drops NULLs ", drops_nulls,
                                  ", every ", every));
        idx_t offered_count = 0;
        auto offered = EveryRow(every, offered_count);

        auto scan = duckdb::TryCreateFilterExecutor(
          *filter, duckdb::FilterReorder::NEVER);
        ASSERT_TRUE(scan);
        SelectionVector selected;
        if (every != 1) {
          selected = EveryRow(every, offered_count);
        }
        auto approved = offered_count;
        const auto returned =
          scan->FilterSelection(selected, input.values, kRows, approved);
        ASSERT_EQ(returned, approved);
        ASSERT_NO_FATAL_FAILURE(ExpectRows(selected, approved, keeps, every));

        duckdb::ExpressionExecutor expression{_context, *filter};
        duckdb::DataChunk chunk;
        chunk.data.emplace_back(Vector::Ref(input.values));
        chunk.SetChildCardinality(kRows);
        SelectionVector accepted{kRows};
        SelectionVector rejected{kRows};
        const auto accepted_count = expression.SelectExpression(
          chunk, accepted, rejected, every == 1 ? nullptr : &offered,
          offered_count);
        ASSERT_NO_FATAL_FAILURE(
          ExpectRows(accepted, accepted_count, keeps, every));
        ASSERT_NO_FATAL_FAILURE(ExpectRows(
          rejected, offered_count - accepted_count, keeps, every, false));
      }
    }
  }
}

TEST_P(RuntimeFilterTest, NarrowsTheSelectionItReturned) {
  auto inputs = Inputs();
  for (const bool drops_nulls : {true, false}) {
    SCOPED_TRACE(drops_nulls);
    const auto filter = Filter(drops_nulls);
    auto scan =
      duckdb::TryCreateFilterExecutor(*filter, duckdb::FilterReorder::NEVER);
    ASSERT_TRUE(scan);
    SelectionVector selected;
    idx_t approved = kRows;
    Rows keeps;
    keeps.fill(true);
    for (auto& input : inputs) {
      SCOPED_TRACE(input.name);
      const auto kept = Kept(input.values, drops_nulls);
      for (idx_t row = 0; row < kRows; ++row) {
        keeps[row] = keeps[row] && kept[row];
      }
      scan->FilterSelection(selected, input.values, kRows, approved);
      ASSERT_NO_FATAL_FAILURE(ExpectRows(selected, approved, keeps, 1));
    }
  }
}

TEST_P(RuntimeFilterTest, PausesWhileAllRowsPass) {
  constexpr idx_t kPausedVectors = 9;
  Vector keys{LogicalType::BIGINT, kRows};
  Vector others{LogicalType::BIGINT, kRows};
  for (idx_t row = 0; row < kRows; ++row) {
    const auto key = static_cast<int64_t>(row) * kStep;
    keys.SetValue(row, Value::BIGINT(key));
    others.SetValue(row, Value::BIGINT(-1 - key));
  }
  FlatVector::SetSize(keys, kRows);
  FlatVector::SetSize(others, kRows);
  const auto kept_count =
    static_cast<idx_t>(absl::c_count(Kept(others, true), true));
  ASSERT_LT(kept_count, kRows / 2);

  const auto filter = Filter(true, 1);
  const auto check = [&](auto&& select) {
    ASSERT_EQ(select(keys), kRows);
    for (idx_t vector = 0; vector < kPausedVectors; ++vector) {
      SCOPED_TRACE(vector);
      ASSERT_EQ(select(others), kRows);
    }
    ASSERT_EQ(select(others), kept_count);
  };

  auto scan =
    duckdb::TryCreateFilterExecutor(*filter, duckdb::FilterReorder::NEVER);
  ASSERT_TRUE(scan);
  check([&](Vector& values) {
    SelectionVector selected;
    idx_t approved = kRows;
    return scan->FilterSelection(selected, values, kRows, approved);
  });

  duckdb::ExpressionExecutor expression{_context, *filter};
  check([&](Vector& values) {
    duckdb::DataChunk chunk;
    chunk.data.emplace_back(Vector::Ref(values));
    chunk.SetChildCardinality(kRows);
    SelectionVector accepted{kRows};
    return expression.SelectExpression(chunk, accepted);
  });
}

TEST_P(RuntimeFilterTest, SkipsBlocksOfNulls) {
  auto nulls = duckdb::NumericStats::CreateEmpty(LogicalType::BIGINT);
  nulls.SetHasNull();
  const auto check = [&](bool drops_nulls) {
    const auto filter = Filter(drops_nulls);
    return duckdb::CompileZonemapChecker(*filter)->Check(nulls, nullptr);
  };
  EXPECT_EQ(check(true), FilterPropagateResult::FILTER_ALWAYS_FALSE);
  EXPECT_EQ(check(false), FilterPropagateResult::NO_PRUNING_POSSIBLE);
}

TEST_P(RuntimeFilterTest, CopiesAreEqual) {
  const auto filter = Filter(true);
  EXPECT_TRUE(filter->Copy()->Equals(*filter));
  EXPECT_FALSE(Filter(false)->Equals(*filter));
}

INSTANTIATE_TEST_SUITE_P(Kinds, RuntimeFilterTest, ::testing::Bool(),
                         [](const auto& info) -> std::string {
                           return info.param ? "Bloom" : "PrefixRange";
                         });

TEST(RuntimeFilterSpanTest, IsWiderThanTheSignedType) {
  const auto span_of = [](const Value& lowest, const Value& highest) {
    duckdb::uhugeint_t span;
    EXPECT_TRUE(
      duckdb::PrefixRangeFilter::TryComputeSpan(lowest, highest, span));
    return span;
  };
  EXPECT_EQ(span_of(Value::TINYINT(-100), Value::TINYINT(100)),
            duckdb::uhugeint_t{200});
  EXPECT_EQ(span_of(Value::SMALLINT(-30000), Value::SMALLINT(30000)),
            duckdb::uhugeint_t{60000});
  EXPECT_EQ(span_of(Value::BIGINT(std::numeric_limits<int64_t>::min()),
                    Value::BIGINT(std::numeric_limits<int64_t>::max())),
            duckdb::uhugeint_t{std::numeric_limits<uint64_t>::max()});
}

TEST(RuntimeFilterSpanTest, SkipsBlocksBetweenKeysFarApart) {
  constexpr idx_t kKeys = 2;
  duckdb::Connection connection;
  auto& context = *connection.context;
  Vector keys{LogicalType::TINYINT, kKeys};
  keys.SetValue(0, Value::TINYINT(-100));
  keys.SetValue(1, Value::TINYINT(100));
  FlatVector::SetSize(keys, kKeys);

  Vector hashes{LogicalType::HASH, kKeys};
  duckdb::VectorOperations::Hash(keys, hashes, kKeys);
  auto bloom = std::make_shared<duckdb::BloomFilter>();
  bloom->Initialize(context, kKeys);
  bloom->InsertHashes(hashes);
  bloom->Seal(context);
  bloom->EnsurePublished();

  const auto prefix_range =
    duckdb::PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::TINYINT);
  prefix_range->Initialize(context, kKeys, Value::TINYINT(-100),
                           Value::TINYINT(100), 1ULL << 26);
  auto state = prefix_range->InitializeBuildState(context);
  prefix_range->InsertKeys(keys, *state);
  prefix_range->MergeBuildState(std::move(state));
  prefix_range->EnsurePublished();

  const auto column = [] {
    std::vector<std::unique_ptr<Expression>> children;
    children.push_back(std::make_unique<duckdb::BoundReferenceExpression>(
      LogicalType::TINYINT, 0));
    return children;
  };
  const duckdb::BoundFunctionExpression by_hash{
    duckdb::BoundScalarFunction{
      duckdb::BloomFilterScalarFun::GetFunction(LogicalType::TINYINT)},
    column(),
    std::make_unique<duckdb::BloomFilterFunctionData>(
      bloom, true, "key", LogicalType::TINYINT, 0.5F, idx_t{0})};
  const duckdb::BoundFunctionExpression by_range{
    duckdb::BoundScalarFunction{
      duckdb::PrefixRangeScalarFun::GetFunction(LogicalType::TINYINT)},
    column(),
    std::make_unique<duckdb::PrefixRangeFunctionData>(
      prefix_range.get(), true, "key", LogicalType::TINYINT, 0.5F, idx_t{0})};
  const auto block = [](int8_t lowest, int8_t highest) {
    auto stats = duckdb::NumericStats::CreateEmpty(LogicalType::TINYINT);
    stats.SetHasNoNull();
    duckdb::NumericStats::SetMin(stats, Value::TINYINT(lowest));
    duckdb::NumericStats::SetMax(stats, Value::TINYINT(highest));
    return stats;
  };
  for (const Expression* filter : {&by_hash, &by_range}) {
    const auto checker = duckdb::CompileZonemapChecker(*filter);
    EXPECT_EQ(checker->Check(block(-99, 99), nullptr),
              FilterPropagateResult::FILTER_ALWAYS_FALSE);
    EXPECT_EQ(checker->Check(block(-100, 100), nullptr),
              FilterPropagateResult::NO_PRUNING_POSSIBLE);
  }
}

}  // namespace
