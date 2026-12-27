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
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <functional>
#include <iresearch/common/enums/join_type.hpp>
#include <iresearch/common/enums/logical_operator_type.hpp>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/numeric_utils.hpp>
#include <iresearch/common/optional_ptr.hpp>
#include <iresearch/common/projection_index.hpp>
#include <iresearch/common/table_index.hpp>
#include <iresearch/common/typedefs.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/optimizer/join_order/join_order_optimizer.hpp>
#include <iresearch/optimizer/join_order/relation_manager.hpp>
#include <iresearch/optimizer/relation_statistics/relation_statistics.hpp>
#include <iresearch/optimizer/relation_statistics/relation_statistics_extractor.hpp>
#include <iresearch/optimizer/relation_statistics/relation_statistics_helper.hpp>
#include <iresearch/planner/bound_result_modifier.hpp>
#include <iresearch/planner/column_binding.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/operator/logical_aggregate.hpp>
#include <iresearch/planner/operator/logical_column_data_get.hpp>
#include <iresearch/planner/operator/logical_comparison_join.hpp>
#include <iresearch/planner/operator/logical_cross_product.hpp>
#include <iresearch/planner/operator/logical_cteref.hpp>
#include <iresearch/planner/operator/logical_distinct.hpp>
#include <iresearch/planner/operator/logical_dummy_scan.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/planner/operator/logical_window.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "optimizer_test_utils.hpp"
#include "test_resources.hpp"

namespace {

using duckdb::BoundColumnRefExpression;
using duckdb::BoundConstantExpression;
using duckdb::ClientContext;
using duckdb::ColumnBinding;
using duckdb::Connection;
using duckdb::DistinctCount;
using duckdb::DistinctCountSource;
using duckdb::DistinctType;
using duckdb::Expression;
using duckdb::Identifier;
using duckdb::idx_t;
using duckdb::JoinOrderOptimizer;
using duckdb::JoinType;
using duckdb::LogicalAggregate;
using duckdb::LogicalColumnDataGet;
using duckdb::LogicalComparisonJoin;
using duckdb::LogicalCrossProduct;
using duckdb::LogicalCTERef;
using duckdb::LogicalDistinct;
using duckdb::LogicalDummyScan;
using duckdb::LogicalFilter;
using duckdb::LogicalOperator;
using duckdb::LogicalOperatorType;
using duckdb::LogicalProjection;
using duckdb::LogicalType;
using duckdb::LogicalWindow;
using duckdb::NumericCast;
using duckdb::optional_ptr;
using duckdb::ProjectionIndex;
using duckdb::RelationManager;
using duckdb::RelationStatisticsHelper;
using duckdb::RelationStats;
using duckdb::RelationStatsExtractor;
using duckdb::TableIndex;
using duckdb::Value;
using irs::utils::downCast;
using tests::FindOperator;
using tests::PlanQuery;

RelationStats CreateStats(const std::vector<ColumnBinding>& bindings,
                          std::span<const idx_t> distinct_counts,
                          idx_t cardinality) {
  RelationStats result;
  if (bindings.size() != distinct_counts.size()) {
    ADD_FAILURE() << "Expected a distinct count for every binding";
    return result;
  }
  result.cardinality = cardinality;
  result.stats_initialized = true;
  result.columns.reserve(bindings.size());
  for (idx_t i = 0; i < bindings.size(); ++i) {
    result.columns.emplace_back(
      bindings[i],
      DistinctCount{distinct_counts[i], DistinctCountSource::EXACT},
      Identifier{absl::StrCat("column_", i)});
  }
  result.Verify(bindings);
  return result;
}

class UnsupportedOutputOperator final : public LogicalOperator {
 public:
  explicit UnsupportedOutputOperator(TableIndex output_index)
    : LogicalOperator{LogicalOperatorType::LOGICAL_PIVOT},
      _output_index{output_index} {}
  std::vector<ColumnBinding> GetColumnBindings() final {
    return {ColumnBinding{_output_index, ProjectionIndex{0}}};
  }

 private:
  void ResolveTypes() final { types = {LogicalType::INTEGER}; }
  TableIndex _output_index;
};

// The extractor's visit counter is private. Each uncached scan estimates its
// cardinality once, each projection requests its name once and each ordinary
// CTE reference invokes its definition callback once.
class CountedDummyScan final : public LogicalDummyScan {
 public:
  CountedDummyScan(TableIndex index, idx_t& visits)
    : LogicalDummyScan{index}, _visits{visits} {}
  idx_t EstimateCardinality(ClientContext& context) final {
    ++_visits;
    return LogicalDummyScan::EstimateCardinality(context);
  }

 private:
  idx_t& _visits;
};

class CountedProjection final : public LogicalProjection {
 public:
  CountedProjection(TableIndex index,
                    std::vector<std::unique_ptr<Expression>> expressions,
                    idx_t& visits)
    : LogicalProjection{index, std::move(expressions)}, _visits{visits} {}
  std::string GetName() const final {
    ++_visits;
    return LogicalProjection::GetName();
  }

 private:
  idx_t& _visits;
};

class RelationStatisticsTest : public ::testing::Test {
 protected:
  std::unique_ptr<LogicalOperator> CreateProjectedDummy(
    TableIndex input_index, TableIndex projection_index) {
    std::vector<std::unique_ptr<Expression>> expressions;
    expressions.push_back(std::make_unique<BoundColumnRefExpression>(
      LogicalType::INTEGER, ColumnBinding{input_index, ProjectionIndex{0}}));
    auto projection = std::make_unique<CountedProjection>(
      projection_index, std::move(expressions), _visits);
    projection->children.push_back(
      std::make_unique<CountedDummyScan>(input_index, _visits));
    return projection;
  }

  void CheckRecursiveCte(std::string_view sql) {
    tests::BeginStatement(*_connection.context);
    absl::Cleanup rollback = [&] { _connection.Rollback(); };
    auto plan = PlanQuery(*_connection.context, sql);
    ASSERT_TRUE(plan);
    JoinOrderOptimizer optimizer{*_connection.context};
    RelationStats stats;
    plan = optimizer.Optimize(std::move(plan), stats);
    ASSERT_TRUE(stats.stats_initialized);
    EXPECT_EQ(stats.cardinality, 1001);
    EXPECT_TRUE(stats.MatchesBindings(plan->GetColumnBindings()));
    ASSERT_EQ(stats.columns.size(), 1);
    EXPECT_EQ(stats.columns[0].distinct_count.distinct_count,
              stats.cardinality);
    EXPECT_EQ(stats.columns[0].distinct_count.source,
              DistinctCountSource::CARDINALITY);
  }

  Connection _connection;
  idx_t _visits = 0;
};

std::unique_ptr<LogicalOperator> CreateConstantProjection(
  TableIndex table_index, idx_t column_count) {
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.reserve(column_count);
  for (idx_t column_idx = 0; column_idx < column_count; ++column_idx) {
    expressions.push_back(std::make_unique<BoundConstantExpression>(
      Value::INTEGER(NumericCast<int32_t>(column_idx))));
  }
  auto projection =
    std::make_unique<LogicalProjection>(table_index, std::move(expressions));
  projection->children.push_back(
    std::make_unique<LogicalDummyScan>(TableIndex{table_index.index + 100}));
  return projection;
}

TEST_F(RelationStatisticsTest, ProjectionPreservesOutputBindings) {
  const TableIndex child_table{10};
  const auto child_bindings =
    LogicalOperator::GenerateColumnBindings(child_table, 2);
  const auto child_stats = CreateStats(child_bindings, {7, 13}, 20);

  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.reserve(3);
  expressions.push_back(std::make_unique<BoundColumnRefExpression>(
    LogicalType::INTEGER, child_bindings[1]));
  expressions.push_back(
    std::make_unique<BoundConstantExpression>(Value::INTEGER(42)));
  expressions.push_back(std::make_unique<BoundColumnRefExpression>(
    LogicalType::INTEGER, child_bindings[0]));
  LogicalProjection projection{TableIndex{20}, std::move(expressions)};

  const auto stats =
    RelationStatisticsHelper::ExtractProjectionStats(projection, child_stats);
  ASSERT_TRUE(stats);
  const auto output_bindings = projection.GetColumnBindings();
  ASSERT_TRUE(stats->MatchesBindings(output_bindings));
  ASSERT_EQ(stats->columns[0].distinct_count.distinct_count, 13);
  ASSERT_EQ(stats->columns[1].distinct_count.distinct_count, 1);
  ASSERT_EQ(stats->columns[1].distinct_count.source,
            DistinctCountSource::EXACT);
  ASSERT_EQ(stats->columns[2].distinct_count.distinct_count, 7);
}

TEST_F(RelationStatisticsTest, GroupAndAggregateUseDistinctBindings) {
  const TableIndex child_table{10};
  const auto child_bindings =
    LogicalOperator::GenerateColumnBindings(child_table, 2);
  const auto child_stats = CreateStats(child_bindings, {5, 17}, 100);

  std::vector<std::unique_ptr<Expression>> aggregates;
  aggregates.push_back(
    std::make_unique<BoundConstantExpression>(Value::BIGINT(1)));
  LogicalAggregate aggregate{TableIndex{20}, TableIndex{21},
                             std::move(aggregates)};
  aggregate.groups.push_back(std::make_unique<BoundColumnRefExpression>(
    LogicalType::INTEGER, child_bindings[1]));
  aggregate.grouping_sets.emplace_back();
  aggregate.grouping_sets.back().insert(ProjectionIndex{0});

  const auto stats =
    RelationStatisticsHelper::ExtractAggregationStats(aggregate, child_stats);
  ASSERT_TRUE(stats);
  const auto output_bindings = aggregate.GetColumnBindings();
  ASSERT_EQ(output_bindings.size(), 2);
  ASSERT_TRUE(stats->MatchesBindings(output_bindings));
  ASSERT_EQ(stats->columns.size(), 2);
  ASSERT_EQ(stats->columns[0].binding,
            ColumnBinding(TableIndex{20}, ProjectionIndex{0}));
  ASSERT_EQ(stats->columns[0].distinct_count.distinct_count, 17);
  ASSERT_EQ(stats->columns[1].binding,
            ColumnBinding(TableIndex{21}, ProjectionIndex{0}));

  RelationManager relation_manager{*_connection.context};
  ASSERT_TRUE(relation_manager.AddRelation(aggregate, nullptr, *stats));
  ColumnBinding normalized_group;
  ColumnBinding normalized_result;
  ASSERT_TRUE(
    relation_manager.TryNormalizeBinding(output_bindings[0], normalized_group));
  ASSERT_TRUE(relation_manager.TryNormalizeBinding(output_bindings[1],
                                                   normalized_result));
  ASSERT_EQ(normalized_group, ColumnBinding(TableIndex{0}, ProjectionIndex{0}));
  ASSERT_EQ(normalized_result,
            ColumnBinding(TableIndex{0}, ProjectionIndex{1}));
}

TEST_F(RelationStatisticsTest, CachesByOperator) {
  auto plan = CreateProjectedDummy(TableIndex{10}, TableIndex{20});
  RelationStatsExtractor extractor{*_connection.context};

  auto first = extractor.Extract(*plan);
  ASSERT_TRUE(first);
  ASSERT_TRUE(first->MatchesBindings(plan->GetColumnBindings()));
  ASSERT_EQ(_visits, 2);
  auto second = extractor.Extract(*plan);
  ASSERT_EQ(second, first);
  ASSERT_EQ(_visits, 2);
}

TEST_F(RelationStatisticsTest, ScanFilterAndProjectionPreserveSqlBindings) {
  // The embedded database is shared. A private schema isolates the table and
  // keeps the original unqualified scan and ANALYZE queries intact.
  _connection.Query("CREATE SCHEMA relation_statistics_test")->ThrowIfError();
  absl::Cleanup drop_schema = [&] {
    const auto result =
      _connection.Query("DROP SCHEMA relation_statistics_test CASCADE");
    EXPECT_FALSE(result->HasError()) << result->GetError();
  };
  _connection.Query("SET search_path = relation_statistics_test")
    ->ThrowIfError();
  _connection
    .Query(
      "CREATE TABLE stats_scan AS SELECT i % 10 AS k, i AS v FROM range(100) "
      "t(i)")
    ->ThrowIfError();
  _connection.Query("ANALYZE stats_scan")->ThrowIfError();
  _connection.BeginTransaction();
  absl::Cleanup rollback = [&] { _connection.Rollback(); };
  auto plan =
    _connection.context->ExtractPlan("SELECT v, k FROM stats_scan WHERE k = 3");
  RelationStatsExtractor extractor{*_connection.context};

  const auto stats = extractor.Extract(*plan);
  ASSERT_TRUE(stats);
  ASSERT_TRUE(stats->MatchesBindings(plan->GetColumnBindings()));
  ASSERT_GT(stats->cardinality, 0);
  ASSERT_LT(stats->cardinality, 100);
  ASSERT_EQ(stats->columns.size(), 2);
  ASSERT_EQ(stats->columns[0].name, Identifier{"v"});
  ASSERT_EQ(stats->columns[1].name, Identifier{"k"});
  auto scan_plan =
    _connection.context->ExtractPlan("SELECT k, v FROM stats_scan");
  RelationStatsExtractor scan_extractor{*_connection.context};
  auto scan = FindOperator(*scan_plan, LogicalOperatorType::LOGICAL_GET);
  ASSERT_TRUE(scan);
  const auto scan_stats = scan_extractor.Extract(*scan);
  ASSERT_TRUE(scan_stats);
  ASSERT_EQ(scan_stats->cardinality, 100);
  ASSERT_EQ(scan_stats->columns.size(), 2);
  ASSERT_GT(scan_stats->columns[0].distinct_count.distinct_count, 0);
  ASSERT_LE(scan_stats->columns[0].distinct_count.distinct_count, 100);
}

TEST_F(RelationStatisticsTest, AlignsUnaryAndJoinOutputs) {
  const auto left_bindings =
    LogicalOperator::GenerateColumnBindings(TableIndex{10}, 2);
  const auto right_bindings =
    LogicalOperator::GenerateColumnBindings(TableIndex{20}, 1);
  const auto left_stats = CreateStats(left_bindings, {7, 11}, 100);
  const auto right_stats = CreateStats(right_bindings, {3}, 4);

  std::vector<std::unique_ptr<Expression>> projection_expressions;
  projection_expressions.reserve(2);
  projection_expressions.push_back(
    std::make_unique<BoundConstantExpression>(Value::INTEGER(1)));
  projection_expressions.push_back(
    std::make_unique<BoundConstantExpression>(Value::INTEGER(2)));
  auto filter_child = std::make_unique<LogicalProjection>(
    TableIndex{10}, std::move(projection_expressions));
  LogicalFilter filter;
  filter.projection_map.push_back(ProjectionIndex{1});
  filter.children.push_back(std::move(filter_child));
  std::vector<std::reference_wrapper<const RelationStats>> unary_children{
    left_stats};
  const auto filter_stats = RelationStatisticsHelper::ExtractOperatorStats(
    filter, *_connection.context, unary_children);
  ASSERT_TRUE(filter_stats);
  ASSERT_EQ(filter_stats->cardinality, 20);
  ASSERT_TRUE(filter_stats->MatchesBindings(filter.GetColumnBindings()));
  ASSERT_EQ(filter_stats->columns[0].distinct_count.distinct_count, 11);

  auto window_child = CreateProjectedDummy(TableIndex{30}, TableIndex{10});
  LogicalWindow window{TableIndex{40}};
  window.expressions.push_back(
    std::make_unique<BoundConstantExpression>(Value::BIGINT(1)));
  window.children.push_back(std::move(window_child));
  const auto single_child_stats =
    CreateStats({ColumnBinding(TableIndex{10}, ProjectionIndex{0})}, {7}, 100);
  std::vector<std::reference_wrapper<const RelationStats>> window_children{
    single_child_stats};
  const auto window_stats = RelationStatisticsHelper::ExtractOperatorStats(
    window, *_connection.context, window_children);
  ASSERT_TRUE(window_stats);
  ASSERT_TRUE(window_stats->MatchesBindings(window.GetColumnBindings()));
  ASSERT_EQ(window_stats->columns.size(), 2);

  LogicalCrossProduct cross_product(
    CreateConstantProjection(TableIndex{10}, 2),
    CreateConstantProjection(TableIndex{20}, 1));
  std::vector<std::reference_wrapper<const RelationStats>> join_children{
    left_stats, right_stats};
  auto cross_stats = RelationStatisticsHelper::ExtractOperatorStats(
    cross_product, *_connection.context, join_children);
  ASSERT_TRUE(cross_stats);
  ASSERT_EQ(cross_stats->cardinality, 400);
  ASSERT_TRUE(cross_stats->MatchesBindings(cross_product.GetColumnBindings()));

  for (auto join_type :
       {JoinType::SEMI, JoinType::INNER, JoinType::LEFT, JoinType::RIGHT,
        JoinType::OUTER, JoinType::ANTI, JoinType::RIGHT_ANTI}) {
    LogicalComparisonJoin join{join_type};
    join.children.push_back(CreateConstantProjection(TableIndex{10}, 2));
    join.children.push_back(CreateConstantProjection(TableIndex{20}, 1));
    const auto join_stats = RelationStatisticsHelper::ExtractOperatorStats(
      join, *_connection.context, join_children);
    ASSERT_TRUE(join_stats);
    ASSERT_TRUE(join_stats->MatchesBindings(join.GetColumnBindings()));
    ASSERT_EQ(join_stats->cardinality,
              (join_type == JoinType::RIGHT_ANTI ? right_stats.cardinality
                                                 : left_stats.cardinality));
  }
}

TEST_F(RelationStatisticsTest, RejectsIncompleteChildLayout) {
  auto projection = CreateProjectedDummy(TableIndex{10}, TableIndex{20});
  const auto incomplete_stats =
    CreateStats({ColumnBinding(TableIndex{11}, ProjectionIndex{0})}, {1}, 1);
  std::vector<std::reference_wrapper<const RelationStats>> child_stats{
    incomplete_stats};
  ASSERT_FALSE(RelationStatisticsHelper::ExtractOperatorStats(
    *projection, *_connection.context, child_stats));
}

TEST_F(RelationStatisticsTest, RejectsUnsupportedOutputOperators) {
  auto child = std::make_unique<LogicalDummyScan>(TableIndex{10});
  const auto child_stats = CreateStats(child->GetColumnBindings(), {1}, 1);
  UnsupportedOutputOperator unsupported{TableIndex{20}};
  unsupported.children.push_back(std::move(child));

  RelationStatsExtractor extractor{*_connection.context};
  ASSERT_FALSE(extractor.Extract(unsupported));

  RelationManager relation_manager{*_connection.context};
  ASSERT_FALSE(relation_manager.AddRelation(unsupported, nullptr, child_stats));
  ASSERT_FALSE(relation_manager.HasCompleteStats());

  auto same_binding_child = std::make_unique<LogicalDummyScan>(TableIndex{30});
  const auto same_binding_stats =
    CreateStats(same_binding_child->GetColumnBindings(), {1}, 1);
  UnsupportedOutputOperator same_binding_unsupported{TableIndex{30}};
  same_binding_unsupported.children.push_back(std::move(same_binding_child));
  RelationManager same_binding_manager{*_connection.context};
  ASSERT_FALSE(same_binding_manager.AddRelation(same_binding_unsupported,
                                                nullptr, same_binding_stats));
  ASSERT_FALSE(same_binding_manager.HasCompleteStats());
}

TEST_F(RelationStatisticsTest, EstimatesDistinctBeforeRegistration) {
  auto child = CreateConstantProjection(TableIndex{30}, 2);
  const auto child_stats = CreateStats(child->GetColumnBindings(), {5, 7}, 20);
  // An empty target list selects every child column for plain DISTINCT.
  LogicalDistinct distinct{{}, DistinctType::DISTINCT};
  distinct.children.push_back(std::move(child));

  std::vector<std::reference_wrapper<const RelationStats>> children{
    child_stats};
  const auto stats = RelationStatisticsHelper::ExtractOperatorStats(
    distinct, *_connection.context, children);
  ASSERT_TRUE(stats);
  ASSERT_TRUE(stats->MatchesBindings(distinct.GetColumnBindings()));
  ASSERT_LT(stats->cardinality, child_stats.cardinality);
  ASSERT_EQ(RelationStatisticsHelper::EstimateDistinctCardinality(
              {DistinctCount(1, DistinctCountSource::EXACT)}, 1),
            1);

  RelationManager relation_manager{*_connection.context};
  ASSERT_TRUE(relation_manager.AddRelation(distinct, nullptr, child_stats));
  ASSERT_TRUE(relation_manager.HasCompleteStats());
}

TEST_F(RelationStatisticsTest, GeneratedScanAndExplainHaveExplicitStatistics) {
  auto in_plan = _connection.context->ExtractPlan(
    "SELECT * FROM range(40) t(i) WHERE i IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, "
    "11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, "
    "29, 30, 31, 32, 33)");
  auto chunk_get =
    FindOperator(*in_plan, LogicalOperatorType::LOGICAL_CHUNK_GET);
  ASSERT_TRUE(chunk_get);
  RelationStatsExtractor chunk_extractor{*_connection.context};
  const auto chunk_stats = chunk_extractor.Extract(*chunk_get);
  ASSERT_TRUE(chunk_stats);
  ASSERT_TRUE(chunk_stats->MatchesBindings(chunk_get->GetColumnBindings()));
  ASSERT_EQ(chunk_stats->cardinality,
            downCast<LogicalColumnDataGet>(*chunk_get).collection->Count());
  ASSERT_GT(chunk_stats->cardinality, 0);

  auto explain_plan = _connection.context->ExtractPlan("EXPLAIN SELECT 42");
  ASSERT_EQ(explain_plan->type, LogicalOperatorType::LOGICAL_EXPLAIN);
  auto unsupported_child =
    std::make_unique<UnsupportedOutputOperator>(TableIndex{50});
  unsupported_child->children.push_back(
    std::make_unique<LogicalDummyScan>(TableIndex{40}));
  ASSERT_FALSE(explain_plan->children.empty());
  explain_plan->children[0] = std::move(unsupported_child);
  RelationStatsExtractor explain_extractor{*_connection.context};
  const auto explain_stats = explain_extractor.Extract(*explain_plan);
  ASSERT_TRUE(explain_stats);
  ASSERT_TRUE(
    explain_stats->MatchesBindings(explain_plan->GetColumnBindings()));
  ASSERT_EQ(explain_stats->cardinality, 3);
}

TEST_F(RelationStatisticsTest, RebindsCteOutputs) {
  auto definition = CreateProjectedDummy(TableIndex{10}, TableIndex{20});
  const TableIndex cte_index{30};
  LogicalCTERef cte_ref{
    TableIndex{40}, cte_index, {LogicalType::INTEGER}, {Identifier{"i"}}};
  RelationStatsExtractor extractor(
    *_connection.context,
    [&](TableIndex index) -> optional_ptr<LogicalOperator> {
      ++_visits;
      return index == cte_index ? optional_ptr<LogicalOperator>(*definition)
                                : nullptr;
    });

  const auto stats = extractor.Extract(cte_ref);
  ASSERT_TRUE(stats);
  ASSERT_TRUE(stats->MatchesBindings(cte_ref.GetColumnBindings()));
  ASSERT_EQ(stats->columns[0].binding,
            ColumnBinding(TableIndex{40}, ProjectionIndex{0}));
  ASSERT_EQ(_visits, 3);
  ASSERT_EQ(extractor.Extract(cte_ref), stats);
  ASSERT_EQ(_visits, 3);
  LogicalCTERef second_ref{
    TableIndex{41}, cte_index, {LogicalType::INTEGER}, {Identifier{"i"}}};
  const auto second_stats = extractor.Extract(second_ref);
  ASSERT_TRUE(second_stats);
  ASSERT_TRUE(second_stats->MatchesBindings(second_ref.GetColumnBindings()));
  ASSERT_EQ(_visits, 4);
}

TEST_F(RelationStatisticsTest, LinearRecursiveCtePreservesOutputLayout) {
  CheckRecursiveCte(R"(
    WITH RECURSIVE values(i) AS (
      SELECT 1
      UNION ALL
      SELECT i + 1 FROM values WHERE i < 10
    )
    SELECT i FROM values
  )");
}

TEST_F(RelationStatisticsTest, RecursiveCteJoinUsesFixpointCardinality) {
  CheckRecursiveCte(R"(
    WITH RECURSIVE values(i) AS (
      SELECT 1
      UNION ALL
      SELECT i + 1 FROM values, (VALUES (1)) extra(j) WHERE i < 10
    )
    SELECT i FROM values
  )");
}

TEST_F(RelationStatisticsTest, RejectsRecurringAndCyclicCtes) {
  const TableIndex cte_index{30};
  LogicalCTERef recurring{
    TableIndex{40}, cte_index, {LogicalType::INTEGER}, {Identifier{"i"}}, true};
  RelationStatsExtractor recurring_extractor(
    *_connection.context,
    [&](TableIndex) -> optional_ptr<LogicalOperator> { return recurring; });
  ASSERT_FALSE(recurring_extractor.Extract(recurring));

  LogicalCTERef cyclic{
    TableIndex{50}, cte_index, {LogicalType::INTEGER}, {Identifier{"i"}}};
  RelationStatsExtractor cyclic_extractor(
    *_connection.context, [&](TableIndex) -> optional_ptr<LogicalOperator> {
      ++_visits;
      return cyclic;
    });
  ASSERT_FALSE(cyclic_extractor.Extract(cyclic));
  ASSERT_EQ(_visits, 1);
}

}  // namespace
