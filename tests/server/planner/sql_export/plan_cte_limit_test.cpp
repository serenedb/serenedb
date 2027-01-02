////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/parser/statement/select.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/operator/recursive_cte.hpp"
#include "server/planner/result_modifier.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/plan.hpp"
#include "tests/server/planner/sql_export/query.hpp"

namespace duckdb::plan_test {

TEST(SqlExportPlanCteLimitTest, PreservesPartialCTEStreamsAndErrors) {
  const ::tests::WorkerThreads one_worker{1};
  Connection connection;
  connection
    .Query(
      "SET max_streaming_buffer_size='1b'; "
      "SET SESSION preserve_insertion_order=true")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE cte_stream AS SELECT CASE WHEN i=4096 THEN 'bad' "
      "ELSE i::VARCHAR END s FROM range(4097)t(i)")
    ->ThrowIfError();
  for (std::string_view scenario : {"producer error", "sorted producer error",
                                    "consumer error", "close consumer"}) {
    SCOPED_TRACE(scenario);
    const bool sorted = scenario == "sorted producer error";
    const bool producer = sorted || scenario == "producer error";
    const bool close = scenario == "close consumer";
    sdb::test::BeginStatement(*connection.context);
    std::string sql;
    if (producer) {
      sql =
        "WITH c AS MATERIALIZED (SELECT CAST(s AS INTEGER) x FROM cte_stream";
      if (sorted) {
        sql += " ORDER BY x";
      }
      sql += ") SELECT x FROM c";
    } else {
      sql =
        "WITH c AS MATERIALIZED (SELECT s FROM cte_stream) "
        "SELECT CAST(s AS INTEGER) FROM c";
    }
    auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
    ASSERT_TRUE(FindLogicalPlanExportOperator(
      *plan, LogicalOperatorType::LOGICAL_MATERIALIZED_CTE));
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(exported.IsSuccess());
    QueryParameters parameters;
    parameters.result_eagerness = ResultEagerness::AUTO;
    auto check = [&](std::unique_ptr<QueryResult> result) {
      if (result->HasError()) {
        EXPECT_TRUE(producer);
        EXPECT_EQ(result->GetErrorObject().errcode,
                  ERRCODE_INVALID_TEXT_REPRESENTATION);
        return idx_t(0);
      }
      EXPECT_TRUE(result->HasBufferedData());
      QueryResultStream<> stream(std::move(result));
      idx_t count = 0;
      while (auto chunk = stream.Fetch()) {
        EXPECT_TRUE(chunk->size() > 0);
        for (idx_t row = 0; row < chunk->size(); ++row) {
          EXPECT_TRUE(chunk->GetValue(0, row) ==
                      Value::INTEGER(static_cast<int32_t>(count + row)));
        }
        count += chunk->size();
        if (close) {
          stream.Close();
          break;
        }
      }
      EXPECT_EQ(stream.HasError(), !close);
      if (stream.HasError()) {
        EXPECT_EQ(stream.GetErrorObject().errcode,
                  ERRCODE_INVALID_TEXT_REPRESENTATION);
      }
      EXPECT_LE(count, 4096);
      if (sorted) {
        EXPECT_EQ(count, 0);
      } else if (!producer) {
        EXPECT_GT(count, 0);
      }
      return count;
    };
    connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
    auto native_count = check(connection.Submit(
      std::make_unique<LogicalPlanStatement>(std::move(plan)), parameters));
    connection.Rollback();
    connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
    auto text_count = check(
      connection.Submit(exported.GetValue().query->ToString(), parameters));
    auto statement = std::make_unique<SelectStatement>();
    statement->node = std::move(exported.GetValue().query);
    auto ast_count = check(connection.Submit(std::move(statement), parameters));
    if (close) {
      EXPECT_EQ(text_count, native_count);
      EXPECT_EQ(ast_count, native_count);
    }
    auto follow_up = PlanValues(TableIndex(1), {{42}});
    follow_up->ResolveOperatorTypes();
    auto resumed = MaterializeSQLExportStream(connection.Submit(
      std::make_unique<LogicalPlanStatement>(std::move(follow_up)),
      parameters));
    test::CheckColumn(*resumed, 0, {42});
  }
}

TEST(SqlExportPlanCteLimitTest, RejectsRecursivePayloadModifiers) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto plan = OptimizeLogicalPlanExportQuery(
    connection,
    "WITH RECURSIVE t(k, v) USING KEY (k, sum(v)) AS "
    "(SELECT 1, 2 UNION ALL SELECT k+1, v FROM t WHERE k<3) SELECT * FROM t");
  auto op = FindLogicalPlanExportOperator(
    *plan, LogicalOperatorType::LOGICAL_RECURSIVE_CTE);
  ASSERT_TRUE(op);
  auto& payload =
    irs::utils::downCast<LogicalRecursiveCTE>(*op).payload_aggregates;
  ASSERT_EQ(payload.size(), 1);
  auto& aggregate = irs::utils::downCast<BoundAggregateExpression>(*payload[0]);
  auto check = [&] {
    auto result = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(result.HasError());
    ASSERT_EQ(result.GetIssues().size(), 1);
    EXPECT_EQ(result.GetIssues()[0].construct,
              LogicalPlanVerificationConstructIdentity::ExportFeature(
                "recursive_payload_modifiers"));
  };
  aggregate.GetAggregateTypeMutable() = AggregateType::DISTINCT;
  check();
  aggregate.GetAggregateTypeMutable() = AggregateType::NON_DISTINCT;
  aggregate.GetFilterMutable() =
    std::make_unique<BoundConstantExpression>(Value::BOOLEAN(false));
  check();
  aggregate.GetFilterMutable().reset();
  auto& order = aggregate.GetOrderBysMutable();
  order = std::make_unique<BoundOrderModifier>();
  ASSERT_TRUE(
    LogicalPlanSQLExporter::Export(*connection.context, *plan).IsSuccess());
  ASSERT_EQ(aggregate.GetChildren().size(), 1);
  order->orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
                             aggregate.GetChildren()[0]->Copy());
  check();
  connection.Rollback();
}

TEST(SqlExportPlanCteLimitTest,
     RejectsRecursiveWrappersWhenInliningIsUnavailable) {
  Connection connection;
  connection.Query("SET threads=1")->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  auto plan = OptimizeLogicalPlanExportQuery(
    connection,
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<3) "
    "SELECT x FROM c LIMIT 1");
  ASSERT_TRUE(FindLogicalPlanExportOperator(
    *plan, LogicalOperatorType::LOGICAL_RECURSIVE_CTE));
  ASSERT_FALSE(FindLogicalPlanExportOperator(
    *plan, LogicalOperatorType::LOGICAL_MATERIALIZED_CTE));
  connection.Query("SET disabled_optimizers='cte_inlining'")->ThrowIfError();
  auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
  ASSERT_TRUE(exported.HasError());
  ASSERT_TRUE(*exported.GetIssues()[0].construct ==
              LogicalPlanVerificationConstructIdentity::ExportFeature(
                "recursive_cte_materialization"));
  connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
  auto native =
    connection.Query(std::make_unique<LogicalPlanStatement>(std::move(plan)));
  native->ThrowIfError();
  test::CheckColumn(*native, 0, {1});
  connection.Rollback();
}

}  // namespace duckdb::plan_test
