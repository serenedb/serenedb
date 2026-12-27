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
#include <gtest/gtest.h>

#include <iresearch/common/projection_index.hpp>
#include <iresearch/common/table_index.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/optimizer/column_binding_replacer.hpp>
#include <iresearch/planner/column_binding.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <memory>
#include <utility>
#include <vector>

namespace {

using duckdb::BindingReplacementGraph;
using duckdb::BoundColumnRefExpression;
using duckdb::BoundConstantExpression;
using duckdb::ColumnBinding;
using duckdb::ColumnBindingRewrite;
using duckdb::Expression;
using duckdb::LogicalFilter;
using duckdb::LogicalOperator;
using duckdb::LogicalProjection;
using duckdb::LogicalType;
using duckdb::ProjectionIndex;
using duckdb::ReplacementBinding;
using duckdb::TableIndex;
using duckdb::Value;
using irs::utils::downCast;

class ColumnBindingRewriteTest : public ::testing::Test {
 protected:
  const ColumnBinding _a{TableIndex{0}, ProjectionIndex{0}};
  const ColumnBinding _b{TableIndex{1}, ProjectionIndex{0}};
  const ColumnBinding _c{TableIndex{2}, ProjectionIndex{0}};
};

const ReplacementBinding* FindEdge(const BindingReplacementGraph& graph,
                                   ColumnBinding binding) {
  const auto it = absl::c_find_if(
    graph, [&](const auto& edge) { return edge.old_binding == binding; });
  return it == graph.end() ? nullptr : &*it;
}

TEST_F(ColumnBindingRewriteTest, PreservesDirectEdges) {
  for (bool reverse : {false, true}) {
    BindingReplacementGraph graph;
    if (reverse) {
      graph.Add(_b, _c);
      graph.Add(_a, _b);
    } else {
      graph.Add(_a, _b);
      graph.Add(_b, _c);
    }
    ASSERT_EQ(graph.Resolve(_a), _c);
    const auto* a = FindEdge(graph, _a);
    const auto* b = FindEdge(graph, _b);
    ASSERT_TRUE(a);
    ASSERT_TRUE(b);
    EXPECT_EQ(a->new_binding, _b);
    EXPECT_EQ(b->new_binding, _c);
  }
  BindingReplacementGraph first;
  first.Add(_a, _b);
  BindingReplacementGraph second;
  second.Add(_b, _c);
  for (bool reverse : {false, true}) {
    BindingReplacementGraph graph;
    graph.Merge(reverse ? second : first);
    graph.Merge(reverse ? first : second);
    ASSERT_EQ(graph.Resolve(_a), _c);
    const auto* a = FindEdge(graph, _a);
    ASSERT_TRUE(a);
    EXPECT_EQ(a->new_binding, _b);
  }
}

TEST_F(ColumnBindingRewriteTest, RejectsAmbiguousProvenance) {
  BindingReplacementGraph graph;
  ASSERT_TRUE(graph.TryAdd({_a, _b}));
  ASSERT_TRUE(graph.TryAdd({_a, _b, LogicalType::BIGINT}));
  const auto* edge = FindEdge(graph, _a);
  ASSERT_TRUE(edge);
  EXPECT_TRUE(edge->replace_type);
  EXPECT_EQ(edge->new_type, LogicalType::BIGINT);
  EXPECT_FALSE(graph.TryAdd({_a, _b, LogicalType::VARCHAR}));

  graph.Add(_b, _c);
  EXPECT_FALSE(graph.TryAdd({_a, _c}));
  EXPECT_FALSE(graph.TryAdd({_c, _a}));

  BindingReplacementGraph reverse_cycle;
  reverse_cycle.Add(_c, _a);
  EXPECT_FALSE(reverse_cycle.TryAdd({_a, _c}));

  BindingReplacementGraph identity;
  EXPECT_TRUE(identity.TryAdd({_a, _a}));
  EXPECT_TRUE(identity.Empty());
}

TEST_F(ColumnBindingRewriteTest, ValidatesOutputBoundaries) {
  const ColumnBinding d{TableIndex{3}, ProjectionIndex{0}};
  BindingReplacementGraph graph;
  graph.Add(_a, _b);
  graph.Add(_b, _c);
  EXPECT_NO_THROW(ColumnBindingRewrite::ValidateOutput({_a}, {_b}, graph));
  EXPECT_NO_THROW(ColumnBindingRewrite::ValidateOutput({_b}, {_b}, graph));
  EXPECT_NO_THROW(ColumnBindingRewrite::ValidateOutput({_a}, {_c}, graph));
  EXPECT_NO_THROW(ColumnBindingRewrite::ValidateOutput({d}, {d}, graph));
}

std::unique_ptr<LogicalOperator> CreateBoundaryPlan(
  TableIndex child_index, ColumnBinding filter_binding) {
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.reserve(2);
  expressions.push_back(
    std::make_unique<BoundConstantExpression>(Value::INTEGER(10)));
  expressions.push_back(
    std::make_unique<BoundConstantExpression>(Value::BIGINT(20)));
  auto filter =
    std::make_unique<LogicalFilter>(std::make_unique<BoundColumnRefExpression>(
      LogicalType::INTEGER, filter_binding));
  filter->projection_map.emplace_back(0);
  filter->children.push_back(
    std::make_unique<LogicalProjection>(child_index, std::move(expressions)));
  return filter;
}

TEST_F(ColumnBindingRewriteTest, StopsAtChildOutputBoundaries) {
  const ColumnBinding a1{_a.table_index, ProjectionIndex{1}};
  const ColumnBinding b1{_b.table_index, ProjectionIndex{1}};
  const ColumnBinding c1{_c.table_index, ProjectionIndex{1}};
  const ReplacementBinding first{_a, b1, LogicalType::BIGINT};
  const ReplacementBinding second{b1, c1, LogicalType::VARCHAR};
  for (bool reverse : {false, true}) {
    BindingReplacementGraph graph;
    graph.Add(reverse ? second : first);
    graph.Add(reverse ? first : second);
    graph.Add(a1, _b);
    auto plan = CreateBoundaryPlan(_b.table_index, _a);
    ColumnBindingRewrite::ApplyToChild(plan, 0, {_a, a1}, graph);
    const auto& filter = downCast<LogicalFilter>(*plan);
    ASSERT_EQ(filter.projection_map.size(), 1);
    EXPECT_EQ(filter.projection_map[0], ProjectionIndex{1});
    ASSERT_FALSE(filter.expressions.empty());
    const auto& expression =
      downCast<BoundColumnRefExpression>(*filter.expressions[0]);
    EXPECT_EQ(expression.Binding(), b1);
    EXPECT_EQ(expression.GetReturnType(), LogicalType::BIGINT);
  }
  BindingReplacementGraph downstream_type;
  downstream_type.Add(_a, b1);
  downstream_type.Add(second);
  auto plan = CreateBoundaryPlan(_b.table_index, _a);
  ColumnBindingRewrite::ApplyToChild(plan, 0, {_a, a1}, downstream_type);
  const auto& filter = downCast<LogicalFilter>(*plan);
  ASSERT_FALSE(filter.expressions.empty());
  const auto& expression =
    downCast<BoundColumnRefExpression>(*filter.expressions[0]);
  EXPECT_EQ(expression.Binding(), b1);
  EXPECT_EQ(expression.GetReturnType(), LogicalType::INTEGER);
}

}  // namespace
