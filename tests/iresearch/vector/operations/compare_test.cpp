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

#include <cstdint>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/comparison_axis.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"

namespace {

using duckdb::ExpressionType;
using duckdb::FlatVector;
using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::SelectionVector;
using duckdb::ValidityMask;
using duckdb::Vector;
using duckdb::VectorOperations;

constexpr idx_t kRows = 197;

constexpr int32_t LeftValue(idx_t row) { return static_cast<int32_t>(row % 3); }
constexpr int32_t RightValue(idx_t row) {
  return static_cast<int32_t>(row / 3 % 3);
}
constexpr bool LeftIsNull(idx_t row) { return row % 5 == 0; }
constexpr bool RightIsNull(idx_t row) { return row % 7 == 0; }

Vector MakeColumn(auto value, auto is_null) {
  Vector column{LogicalType::INTEGER, kRows};
  FlatVector::SetSize(column, kRows);
  auto* data = FlatVector::GetDataMutable<int32_t>(column);
  for (idx_t row = 0; row < kRows; ++row) {
    data[row] = value(row);
    if (is_null(row)) {
      FlatVector::SetNull(column, row, true);
    }
  }
  return column;
}

bool Holds(ExpressionType type, idx_t row) {
  return irs::Resolve<duckdb::Comparisons>(type, [&]<typename OP> {
    return duckdb::ComparisonOperationWrapper<OP>::Operation(
      LeftValue(row), RightValue(row), LeftIsNull(row), RightIsNull(row));
  });
}

TEST(Compare, EveryTypeHasItsComparison) {
  const auto left = MakeColumn(LeftValue, LeftIsNull);
  const auto right = MakeColumn(RightValue, RightIsNull);
  for (const auto type : duckdb::Comparisons::kKeys) {
    SCOPED_TRACE(magic_enum::enum_name(type));
    const bool compares_nulls = duckdb::ComparisonAcceptsNulls(type);
    Vector result{LogicalType::BOOLEAN};
    VectorOperations::Compare(type, left, right, result);
    ASSERT_EQ(kRows, result.size());
    const auto answers = result.Values<bool>();
    for (idx_t row = 0; row < kRows; ++row) {
      const bool is_null =
        !compares_nulls && (LeftIsNull(row) || RightIsNull(row));
      ASSERT_EQ(!is_null, answers[row].IsValid()) << "row " << row;
      if (!is_null) {
        ASSERT_EQ(Holds(type, row), answers[row].GetValue()) << "row " << row;
      }
    }
  }
}

TEST(Compare, EveryTypeSelectsItsRows) {
  const auto left = MakeColumn(LeftValue, LeftIsNull);
  const auto right = MakeColumn(RightValue, RightIsNull);
  for (const auto type : duckdb::Comparisons::kKeys) {
    SCOPED_TRACE(magic_enum::enum_name(type));
    const bool compares_nulls = duckdb::ComparisonAcceptsNulls(type);
    SelectionVector selected{kRows};
    SelectionVector others{kRows};
    ValidityMask known{kRows};
    known.SetAllValid(kRows);
    const auto count = VectorOperations::Select(
      type, left, right, nullptr, kRows, &selected, &others, &known);
    idx_t at = 0;
    for (idx_t row = 0; row < kRows; ++row) {
      const bool is_null =
        !compares_nulls && (LeftIsNull(row) || RightIsNull(row));
      ASSERT_EQ(!is_null, known.RowIsValid(row)) << "row " << row;
      if (Holds(type, row)) {
        ASSERT_LT(at, count);
        ASSERT_EQ(row, selected.get_index(at++));
      } else {
        ASSERT_EQ(row, others.get_index(row - at));
      }
    }
    ASSERT_EQ(at, count);
  }
}

}  // namespace
