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

#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>

#include "engine_context.hpp"

namespace {

using duckdb::BoundConstantExpression;
using duckdb::ExpressionExecutor;
using duckdb::ListValue;
using duckdb::LogicalType;
using duckdb::Value;
using FoldResult = ExpressionExecutor::FoldResult;

TEST(ExpressionExecutor, PreservesConstantCollation) {
  BoundConstantExpression expr{Value{"text"}};
  expr.SetReturnType(LogicalType::VARCHAR_COLLATION("nocase"));
  const auto copy = expr.Copy();
  auto& context = sdb::test::EngineContext();
  Value result;
  ASSERT_TRUE(ExpressionExecutor::TryEvaluateFoldable(context, *copy, result));
  EXPECT_EQ(duckdb::StringType::GetCollation(result.type()), "nocase");
  EXPECT_EQ(result, Value{"text"});
}

Value FoldAtLimit(const Value& value, size_t count) {
  auto& context = sdb::test::EngineContext();
  const BoundConstantExpression expr{value};
  const auto limit = count * sizeof(Value);
  Value result;
  EXPECT_EQ(
    ExpressionExecutor::EvaluateFoldable(context, expr, result, limit - 1),
    FoldResult::TOO_LARGE);
  EXPECT_EQ(ExpressionExecutor::EvaluateFoldable(context, expr, result, limit),
            FoldResult::FOLDED);
  EXPECT_EQ(result.type(), value.type());
  EXPECT_TRUE(Value::NotDistinctFrom(result, value));
  return result;
}

TEST(ExpressionExecutor, ReusesConstantListWithinCallerLimit) {
  const auto list = Value::LIST(
    LogicalType::VARCHAR, {Value{LogicalType::VARCHAR}, "a long string value"});
  const auto& children = ListValue::GetChildren(list);
  const auto folded = FoldAtLimit(list, 3);
  EXPECT_EQ(&ListValue::GetChildren(folded), &children);
  const auto scalar = ExpressionExecutor::EvaluateScalar(
    sdb::test::EngineContext(), BoundConstantExpression{list});
  EXPECT_EQ(&ListValue::GetChildren(scalar), &children);
}

TEST(ExpressionExecutor, CountsNullAndEmptyLists) {
  FoldAtLimit(Value{LogicalType::LIST(LogicalType::INTEGER)}, 1);
  FoldAtLimit(Value::LIST(LogicalType::INTEGER, {}), 1);
}

TEST(ExpressionExecutor, CountsNestedValuesRecursively) {
  const auto pair = Value::ARRAY(LogicalType::INTEGER, {1, 2});
  const auto row = Value::STRUCT({{"pair", pair}, {"flag", Value{true}}});
  FoldAtLimit(Value::LIST({row}), 6);
}

}  // namespace
