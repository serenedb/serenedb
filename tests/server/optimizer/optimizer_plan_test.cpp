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

#include <absl/cleanup/cleanup.h>
#include <gtest/gtest.h>

#include <iresearch/common/enums/logical_operator_type.hpp>
#include <iresearch/common/projection_index.hpp>
#include <iresearch/common/table_index.hpp>
#include <iresearch/common/typedefs.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/execution/column_binding_resolver.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/optimizer/build_probe_side_optimizer.hpp>
#include <iresearch/optimizer/optimizer.hpp>
#include <iresearch/optimizer/remove_unused_columns.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/column_binding.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/operator/logical_cte.hpp>
#include <iresearch/planner/operator/logical_dummy_scan.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "optimizer_test_utils.hpp"
#include "test_resources.hpp"

namespace {

using duckdb::Binder;
using duckdb::BoundColumnRefExpression;
using duckdb::BoundConstantExpression;
using duckdb::BuildProbeSideOptimizer;
using duckdb::ColumnBinding;
using duckdb::ColumnBindingResolver;
using duckdb::Connection;
using duckdb::Expression;
using duckdb::idx_t;
using duckdb::LogicalCTE;
using duckdb::LogicalDummyScan;
using duckdb::LogicalFilter;
using duckdb::LogicalOperator;
using duckdb::LogicalOperatorType;
using duckdb::LogicalProjection;
using duckdb::LogicalType;
using duckdb::Optimizer;
using duckdb::ProjectionIndex;
using duckdb::RemoveUnusedColumns;
using duckdb::TableIndex;
using duckdb::Value;
using irs::utils::downCast;
using tests::FindOperator;
using tests::PlanQuery;

const TableIndex kChildTable{1000};
const TableIndex kOutputTable{1001};

std::unique_ptr<Expression> BooleanColumn(idx_t index) {
  return std::make_unique<BoundColumnRefExpression>(
    LogicalType::BOOLEAN, ColumnBinding{kChildTable, ProjectionIndex{index}});
}

std::unique_ptr<LogicalProjection> CreatePrunableProjection() {
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.reserve(3);
  for (idx_t i = 0; i < 3; ++i) {
    expressions.push_back(
      std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true)));
  }
  auto projection =
    std::make_unique<LogicalProjection>(kChildTable, std::move(expressions));
  projection->children.push_back(
    std::make_unique<LogicalDummyScan>(TableIndex{kChildTable.index + 1000}));
  return projection;
}

void ResolveAndVerify(LogicalOperator& plan) {
  // ResolveOperatorTypes already visits every descendant in this planner.
  plan.ResolveOperatorTypes();
  ColumnBindingResolver resolver{true};
  ASSERT_NO_THROW(resolver.VisitOperator(plan));
}

void ApplyColumnPruning(Connection& connection,
                        std::unique_ptr<LogicalOperator>& plan) {
  ASSERT_NO_FATAL_FAILURE(ResolveAndVerify(*plan));
  {
    auto binder = Binder::CreateBinder(*connection.context);
    Optimizer optimizer{*binder, *connection.context};
    RemoveUnusedColumns remove_unused{optimizer};
    remove_unused.VisitOperator(plan);
  }
  ResolveAndVerify(*plan);
}

void CheckPruning(std::span<const idx_t> predicate_columns,
                  std::vector<ProjectionIndex> projection_map,
                  std::unique_ptr<Expression> output_expression,
                  ProjectionIndex expected) {
  Connection connection;
  auto filter =
    std::make_unique<LogicalFilter>(BooleanColumn(predicate_columns.front()));
  for (const auto index : predicate_columns.subspan(1)) {
    filter->expressions.push_back(BooleanColumn(index));
  }
  filter->projection_map = std::move(projection_map);
  filter->children.push_back(CreatePrunableProjection());
  auto& filter_ref = *filter;

  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.push_back(std::move(output_expression));
  std::unique_ptr<LogicalOperator> plan =
    std::make_unique<LogicalProjection>(kOutputTable, std::move(expressions));
  plan->children.push_back(std::move(filter));
  tests::BeginStatement(*connection.context);
  {
    absl::Cleanup rollback = [&] { connection.Rollback(); };
    ASSERT_NO_FATAL_FAILURE(ApplyColumnPruning(connection, plan));
  }
  EXPECT_EQ(filter_ref.projection_map, std::vector<ProjectionIndex>{expected});
  ASSERT_FALSE(filter_ref.children.empty());
  EXPECT_EQ(filter_ref.children[0]->GetColumnBindings(),
            (std::vector<ColumnBinding>{{kChildTable, ProjectionIndex{0}},
                                        {kChildTable, ProjectionIndex{1}}}));
  EXPECT_EQ(filter_ref.GetColumnBindings(),
            (std::vector<ColumnBinding>{{kChildTable, expected}}));
}

TEST(RemoveUnusedColumnsTest, RemovesDeadProjectionEntries) {
  CheckPruning({1}, {ProjectionIndex{0}, ProjectionIndex{2}}, BooleanColumn(0),
               ProjectionIndex{0});
}

TEST(RemoveUnusedColumnsTest, RemapsRetainedProjectionEntries) {
  CheckPruning({1}, {ProjectionIndex{2}}, BooleanColumn(2), ProjectionIndex{1});
}

TEST(RemoveUnusedColumnsTest, FollowsReplacementsBeforeMatchingProjection) {
  CheckPruning({2}, {ProjectionIndex{1}}, BooleanColumn(1), ProjectionIndex{0});
}

TEST(RemoveUnusedColumnsTest, RetainsMinimumLayoutForRemovedProjection) {
  CheckPruning({0, 1}, {ProjectionIndex{2}},
               std::make_unique<BoundConstantExpression>(Value::INTEGER(42)),
               ProjectionIndex{0});
}

TEST(RemoveUnusedColumnsTest, DistinguishesRemovedAndShiftedBindings) {
  CheckPruning({0, 2}, {ProjectionIndex{1}},
               std::make_unique<BoundConstantExpression>(Value::INTEGER(42)),
               ProjectionIndex{0});
}

void CheckRecursivePruning(std::string_view sql,
                           std::vector<ProjectionIndex> projection_map) {
  Connection connection;
  tests::BeginStatement(*connection.context);
  absl::Cleanup rollback = [&] { connection.Rollback(); };
  auto plan = PlanQuery(*connection.context, sql);
  ASSERT_TRUE(plan);
  auto* recursive =
    FindOperator(*plan, LogicalOperatorType::LOGICAL_RECURSIVE_CTE);
  ASSERT_TRUE(recursive);
  ASSERT_GE(recursive->children.size(), 2);
  auto* filter =
    FindOperator(*recursive->children[1], LogicalOperatorType::LOGICAL_FILTER);
  ASSERT_TRUE(filter);
  auto& filter_ref = downCast<LogicalFilter>(*filter);
  ASSERT_FALSE(filter_ref.children.empty());
  ASSERT_EQ(filter_ref.children[0]->GetColumnBindings().size(), 3);
  filter_ref.projection_map = std::move(projection_map);
  ASSERT_NO_FATAL_FAILURE(ApplyColumnPruning(connection, plan));
  EXPECT_EQ(filter_ref.projection_map,
            std::vector<ProjectionIndex>{ProjectionIndex{1}});
  ASSERT_FALSE(filter_ref.children.empty());
  EXPECT_EQ(filter_ref.children[0]->GetColumnBindings().size(), 2);
}

TEST(RemoveUnusedColumnsTest, RecursiveCteRemapsProjectionOnlyOnce) {
  CheckRecursivePruning(R"(
    WITH RECURSIVE t(unused, a, b) AS (
      SELECT 100, 1, 10
      UNION ALL
      SELECT 100, 4, b + 10 FROM t WHERE a < 3
    )
    SELECT b FROM t
  )",
                        {ProjectionIndex{2}});
}

TEST(RemoveUnusedColumnsTest,
     RecursiveCteDistinguishesRemovedAndShiftedBindings) {
  CheckRecursivePruning(R"(
    WITH RECURSIVE t(a, unused, b) AS (
      SELECT 1, 100, 10
      UNION ALL
      SELECT 4, 100, b + 10 FROM t WHERE a < 3
    )
    SELECT b FROM t
  )",
                        {ProjectionIndex{1}, ProjectionIndex{2}});
}

void SetAsymmetricEstimates(LogicalOperator& cross) {
  ASSERT_EQ(cross.type, LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
  ASSERT_EQ(cross.children.size(), 2);
  cross.children[0]->SetEstimatedCardinality(1);
  cross.children[1]->SetEstimatedCardinality(1000);
}

void CheckOrdinaryFlip(Connection& connection, LogicalOperator& plan,
                       LogicalOperator& search_root) {
  auto* cross =
    FindOperator(search_root, LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
  ASSERT_TRUE(cross);
  ASSERT_NO_FATAL_FAILURE(SetAsymmetricEstimates(*cross));
  auto* left = cross->children[0].get();
  BuildProbeSideOptimizer optimizer{*connection.context, plan};
  optimizer.VisitOperator(plan);
  ASSERT_EQ(cross->children[1].get(), left);
}

TEST(BuildProbeSideOptimizerTest, PreservesCorrelatedRecursiveDomainBuildSide) {
  Connection connection;
  tests::BeginStatement(*connection.context);
  absl::Cleanup rollback = [&] { connection.Rollback(); };
  constexpr std::string_view kCorrelatedQuery = R"(
    SELECT c.v, (
      SELECT count(*) FROM (
        WITH RECURSIVE t(i) AS (
          SELECT i FROM (VALUES (0)) a(i), range(1000) b(j)
          UNION ALL
          SELECT i + 1 FROM t WHERE i < c.v
        )
        SELECT * FROM t
      )
    )
    FROM (VALUES (2), (3)) c(v)
  )";
  auto plan = PlanQuery(*connection.context, kCorrelatedQuery);
  ASSERT_TRUE(plan);
  auto* cte = FindOperator(*plan, LogicalOperatorType::LOGICAL_RECURSIVE_CTE);
  ASSERT_TRUE(cte);
  ASSERT_EQ(downCast<LogicalCTE>(*cte).correlated_columns.size(), 1);
  plan->ResolveOperatorTypes();
  ASSERT_FALSE(cte->children.empty());
  auto* anchor = cte->children[0].get();
  ASSERT_EQ(anchor->type, LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
  ASSERT_EQ(anchor->children.size(), 2);
  auto* nested = FindOperator(*anchor->children[0],
                              LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
  ASSERT_TRUE(nested);
  ASSERT_EQ(anchor->GetColumnBindings().size(), anchor->types.size());
  cte->children[0] = LogicalProjection::CreateResolvedIdentity(
    TableIndex{1000}, std::move(cte->children[0]));
  ASSERT_NO_FATAL_FAILURE(SetAsymmetricEstimates(*anchor));
  ASSERT_NO_FATAL_FAILURE(SetAsymmetricEstimates(*nested));
  auto* anchor_domain = anchor->children[1].get();
  auto* nested_left = nested->children[0].get();
  BuildProbeSideOptimizer optimizer{*connection.context, *plan};
  optimizer.VisitOperator(*plan);
  ASSERT_EQ(anchor->children[1].get(), anchor_domain);
  ASSERT_EQ(nested->children[1].get(), nested_left);
  const auto result = connection.Query(kCorrelatedQuery);
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->GetNames().size(), result->GetTypes().size());
  ASSERT_EQ(result->GetTypes().size(), 2);
  ASSERT_EQ(result->RowCount(), 2);
  const auto rows = result->Collection().GetRows();
  // The original column helper returned a boolean that its caller discarded.
  // Each expected value must participate in the regression check.
  const Value expected[2][2] = {{2, 3}, {3000, 4000}};
  for (idx_t column = 0; column < 2; ++column) {
    for (idx_t row = 0; row < 2; ++row) {
      EXPECT_TRUE(Value::DefaultValuesAreEqual(rows.GetValue(column, row),
                                               expected[column][row]))
        << "column " << column << ", row " << row;
    }
  }
  auto uncorrelated_plan = PlanQuery(*connection.context, R"(
    WITH RECURSIVE t(i, j) AS (
      SELECT i, j FROM (VALUES (1)) a(i), range(1000) b(j)
      UNION ALL
      SELECT i, j FROM t WHERE false
    )
    SELECT * FROM t
  )");
  ASSERT_TRUE(uncorrelated_plan);
  auto* uncorrelated = FindOperator(*uncorrelated_plan,
                                    LogicalOperatorType::LOGICAL_RECURSIVE_CTE);
  ASSERT_TRUE(uncorrelated);
  ASSERT_FALSE(uncorrelated->children.empty());
  ASSERT_NO_FATAL_FAILURE(CheckOrdinaryFlip(connection, *uncorrelated_plan,
                                            *uncorrelated->children[0]));
  auto ordinary_plan = PlanQuery(
    *connection.context, "SELECT * FROM (VALUES (1)) a(i), range(1000) b(j)");
  ASSERT_TRUE(ordinary_plan);
  CheckOrdinaryFlip(connection, *ordinary_plan, *ordinary_plan);
}

}  // namespace
