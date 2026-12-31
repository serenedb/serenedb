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

#include "iresearch/types/comparison_axis.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace {

using duckdb::ExpressionType;

template<typename Axis>
void ReachesItsComparisonsOnly() {
  for (const auto type : magic_enum::enum_values<ExpressionType>()) {
    const auto reached = irs::ResolveOr<Axis>(
      type, []<typename, ExpressionType K> { return K; },
      [] { return ExpressionType::INVALID; });
    EXPECT_EQ(reached, Axis::Contains(type) ? type : ExpressionType::INVALID)
      << magic_enum::enum_name(type);
  }
}

TEST(comparison_axis_test, reaches_its_comparisons_only) {
  ReachesItsComparisonsOnly<duckdb::ValueComparisons>();
  ReachesItsComparisonsOnly<duckdb::Comparisons>();
  EXPECT_FALSE(duckdb::ValueComparisons::Contains(
    ExpressionType::COMPARE_NOT_DISTINCT_FROM));
  EXPECT_TRUE(
    duckdb::Comparisons::Contains(ExpressionType::COMPARE_NOT_DISTINCT_FROM));
}

TEST(comparison_axis_test, compares_as_the_type_says) {
  const auto holds = [](ExpressionType type, int32_t left, int32_t right) {
    return irs::Resolve<duckdb::ValueComparisons>(
      type, [&]<typename OP> { return OP::Operation(left, right); });
  };
  EXPECT_TRUE(holds(ExpressionType::COMPARE_EQUAL, 1, 1));
  EXPECT_FALSE(holds(ExpressionType::COMPARE_EQUAL, 1, 2));
  EXPECT_TRUE(holds(ExpressionType::COMPARE_NOTEQUAL, 1, 2));
  EXPECT_FALSE(holds(ExpressionType::COMPARE_NOTEQUAL, 1, 1));
  EXPECT_TRUE(holds(ExpressionType::COMPARE_LESSTHAN, 1, 2));
  EXPECT_FALSE(holds(ExpressionType::COMPARE_LESSTHAN, 1, 1));
  EXPECT_TRUE(holds(ExpressionType::COMPARE_GREATERTHAN, 2, 1));
  EXPECT_FALSE(holds(ExpressionType::COMPARE_GREATERTHAN, 1, 1));
  EXPECT_TRUE(holds(ExpressionType::COMPARE_LESSTHANOREQUALTO, 1, 1));
  EXPECT_FALSE(holds(ExpressionType::COMPARE_LESSTHANOREQUALTO, 2, 1));
  EXPECT_TRUE(holds(ExpressionType::COMPARE_GREATERTHANOREQUALTO, 1, 1));
  EXPECT_FALSE(holds(ExpressionType::COMPARE_GREATERTHANOREQUALTO, 1, 2));
}

}  // namespace
