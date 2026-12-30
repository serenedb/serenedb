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

#include <atomic>
#include <cstdint>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/projection_index.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/set.hpp"
#include "server/optimizer/aggregate_rewrite.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/type.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/session/connection.hpp"
#include "tests/server/test_functions.hpp"

namespace {

using duckdb::AggregateFunction;
using duckdb::AggregateRewriteCostInput;
using duckdb::AggregateRewriteInput;
using duckdb::AggregateRewritePlan;
using duckdb::AggregateRewritePolicy;
using duckdb::AggregateRewriteSource;
using duckdb::BoundColumnRefExpression;
using duckdb::BuiltinFunctions;
using duckdb::ColumnBinding;
using duckdb::Expression;
using duckdb::FunctionBinder;
using duckdb::GetBuiltinAggregateFunction;
using duckdb::Identifier;
using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::OptimizerType;
using duckdb::ProjectionIndex;
using duckdb::TableIndex;

constinit std::atomic<idx_t> gRewriteCalls{0};
constinit std::atomic<idx_t> gCostCalls{0};
constinit std::atomic<bool> gCostSawCardinality{false};

std::unique_ptr<Expression> BigintColumn(TableIndex table, idx_t column) {
  return std::make_unique<BoundColumnRefExpression>(
    LogicalType::BIGINT, ColumnBinding{table, ProjectionIndex{column}});
}

std::unique_ptr<AggregateRewritePlan> RewriteDagAggregate(
  AggregateRewriteInput& input) {
  ++gRewriteCalls;
  auto& optimizer = *input.optimizer;
  const auto& groups = input.op->groups;
  auto& binder = optimizer.binder;
  auto plan = std::make_unique<AggregateRewritePlan>();
  plan->stages.reserve(4);

  std::vector<std::unique_ptr<Expression>> distinct_groups;
  distinct_groups.reserve(groups.size() + 1);
  for (const auto& group : groups) {
    distinct_groups.push_back(group->Copy());
  }
  distinct_groups.push_back(input.aggregate.GetChildren()[0]->Copy());
  const auto distinct_group_index = binder.GenerateTableIndex();
  const auto distinct_aggregate_index = binder.GenerateTableIndex();
  plan->stages.emplace_back(
    distinct_group_index, distinct_aggregate_index,
    std::vector<AggregateRewriteSource>{AggregateRewriteSource::Input()},
    std::move(distinct_groups), std::vector<std::unique_ptr<Expression>>{});

  const auto stage_groups = [&](TableIndex group_index) {
    std::vector<std::unique_ptr<Expression>> result;
    result.reserve(groups.size());
    for (idx_t i = 0; i < groups.size(); ++i) {
      result.push_back(std::make_unique<BoundColumnRefExpression>(
        groups[i]->GetReturnType(),
        ColumnBinding{group_index, ProjectionIndex{i}}));
    }
    return result;
  };
  const auto bind = [&](const Identifier& name, TableIndex table,
                        idx_t column) {
    auto function =
      GetBuiltinAggregateFunction(input.context, name, {LogicalType::BIGINT});
    FunctionBinder function_binder{input.context};
    std::vector<std::unique_ptr<Expression>> children;
    children.push_back(BigintColumn(table, column));
    return function_binder.BindAggregateFunction(std::move(function),
                                                 std::move(children));
  };
  for (const auto& name : {Identifier{"max"}, Identifier{"min"}}) {
    auto branch_groups = stage_groups(distinct_group_index);
    std::vector<std::unique_ptr<Expression>> aggregates;
    aggregates.push_back(bind(name, distinct_group_index, groups.size()));
    const auto group_index = binder.GenerateTableIndex();
    const auto aggregate_index = binder.GenerateTableIndex();
    plan->stages.emplace_back(
      group_index, aggregate_index,
      std::vector<AggregateRewriteSource>{AggregateRewriteSource::Stage(0)},
      std::move(branch_groups), std::move(aggregates));
  }
  auto final_groups = stage_groups(plan->stages[1].group_index);
  std::vector<std::unique_ptr<Expression>> final_aggregates;
  final_aggregates.reserve(2);
  final_aggregates.push_back(bind("max", plan->stages[1].aggregate_index, 0));
  final_aggregates.push_back(bind("min", plan->stages[2].aggregate_index, 0));
  const auto final_group_index = binder.GenerateTableIndex();
  const auto final_aggregate_index = binder.GenerateTableIndex();
  plan->stages.emplace_back(
    final_group_index, final_aggregate_index,
    std::vector<AggregateRewriteSource>{AggregateRewriteSource::Stage(1),
                                        AggregateRewriteSource::Stage(2)},
    std::move(final_groups), std::move(final_aggregates));
  plan->result_stage = 3;
  plan->result =
    optimizer.BindScalarFunction("+", BigintColumn(final_aggregate_index, 0),
                                 BigintColumn(final_aggregate_index, 1));
  return plan;
}

bool CostDagAggregate(AggregateRewriteCostInput& input) {
  ++gCostCalls;
  gCostSawCardinality = input.input_cardinality.IsValid();
  return true;
}

void AddRewritten(BuiltinFunctions& loader, const Identifier& name,
                  AggregateRewritePolicy policy, OptimizerType optimizer_type,
                  duckdb::aggregate_rewrite_cost_t cost) {
  AggregateFunction function =
    *loader.FindAggregate("count")->functions.functions[0];
  function.SetName(name);
  function.SetRewriteCallback(RewriteDagAggregate, policy, optimizer_type,
                              cost);
  loader.AddFunction(std::move(function));
}

void RegisterRewritten(BuiltinFunctions& loader) {
  AddRewritten(loader, "test_dag_aggregate", AggregateRewritePolicy::MANDATORY,
               OptimizerType::INVALID, nullptr);
  AddRewritten(loader, "test_costed_dag_aggregate",
               AggregateRewritePolicy::COST_BASED,
               OptimizerType::AGGREGATE_REUSE, CostDagAggregate);
}

SDB_TEST_FUNCTIONS kRewritten{"rewritten aggregates", &RegisterRewritten};

class AggregateRewriteTest : public ::testing::Test {
 protected:
  duckdb::Connection _connection;
};

TEST_F(AggregateRewriteTest, PlanSupportsFanOutAndBranchJoins) {
  gRewriteCalls = 0;
  auto result = _connection.Query(
    "SELECT g, test_dag_aggregate(v::BIGINT) "
    "FROM (VALUES (1, 2), (1, 4), (1, 4), (2, 3), (NULL, 2), (NULL, 5)) t(g, "
    "v) "
    "GROUP BY g ORDER BY g NULLS LAST");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->RowCount(), 3);
  ASSERT_EQ(result->GetTypes().size(), 2);
  const auto& rows = result->Collection();
  EXPECT_EQ(rows.GetValue(1, 0).GetValue<int64_t>(), 6);
  EXPECT_EQ(rows.GetValue(1, 1).GetValue<int64_t>(), 6);
  EXPECT_EQ(rows.GetValue(1, 2).GetValue<int64_t>(), 7);
  EXPECT_EQ(gRewriteCalls.load(), 1);

  gRewriteCalls = 0;
  _connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
  result = _connection.Query(
    "SELECT test_dag_aggregate(v::BIGINT) FROM (VALUES (2), (4), (4)) t(v)");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->Collection().GetValue(0, 0).GetValue<int64_t>(), 6);
  EXPECT_EQ(gRewriteCalls.load(), 1);
}

TEST_F(AggregateRewriteTest, PolicyControlsStrategySelection) {
  gRewriteCalls = 0;
  gCostCalls = 0;
  gCostSawCardinality = false;
  constexpr std::string_view kQuery =
    "SELECT test_costed_dag_aggregate(i::BIGINT) FROM range(2, 5) t(i)";
  auto result = _connection.Query(kQuery);
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->Collection().GetValue(0, 0).GetValue<int64_t>(), 6);
  EXPECT_EQ(gCostCalls.load(), 1);
  EXPECT_TRUE(gCostSawCardinality.load());
  EXPECT_EQ(gRewriteCalls.load(), 1);

  _connection.Query("SET disabled_optimizers='aggregate_reuse'")
    ->ThrowIfError();
  gRewriteCalls = 0;
  gCostCalls = 0;
  result = _connection.Query(kQuery);
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->Collection().GetValue(0, 0).GetValue<int64_t>(), 3);
  EXPECT_EQ(gCostCalls.load(), 0);
  EXPECT_EQ(gRewriteCalls.load(), 0);
}

}  // namespace
