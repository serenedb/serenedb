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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <memory>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/parser/statement/select.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/top_n.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/plan.hpp"
#include "tests/server/planner/sql_export/query.hpp"

namespace duckdb::plan_test {

using irs::utils::downCast;

TEST(SqlExportPlanCteLimitTest, PreservesPartialCTEStreamsAndErrors) {
  Connection connection;
  connection.Query("SET GLOBAL threads=1; SET max_streaming_buffer_size='1b'")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE cte_stream AS SELECT CASE WHEN i=4096 THEN 'bad' ELSE "
      "'1' "
      "END s FROM range(4097)t(i)")
    ->ThrowIfError();
  for (auto scenario : {"producer error", "consumer error", "close consumer"}) {
    SCOPED_TRACE(scenario);
    const bool producer = std::string(scenario) == "producer error";
    const bool finish = std::string(scenario) == "consumer error";
    sdb::test::BeginStatement(*connection.context);
    auto plan = OptimizeLogicalPlanExportQuery(
      connection, producer ? "WITH c AS MATERIALIZED (SELECT CAST(s AS "
                             "INTEGER) x FROM cte_stream) SELECT x FROM c"
                           : "WITH c AS MATERIALIZED (SELECT s FROM "
                             "cte_stream) SELECT CAST(s AS INTEGER) FROM c");
    ASSERT_TRUE(FindLogicalPlanExportOperator(
      *plan, LogicalOperatorType::LOGICAL_MATERIALIZED_CTE));
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(exported.IsSuccess());
    QueryParameters parameters;
    parameters.result_eagerness = ResultEagerness::AUTO;
    auto check = [&](std::unique_ptr<QueryResult> result) {
      if (result->HasError()) {
        EXPECT_TRUE(producer);
        EXPECT_TRUE(result->GetErrorType() == ExceptionType::CONVERSION);
        return idx_t(0);
      }
      EXPECT_FALSE(result->HasError());
      EXPECT_TRUE(result->HasBufferedData());
      QueryResultStream<> stream(std::move(result));
      idx_t count = 0;
      while (auto chunk = stream.Fetch()) {
        EXPECT_TRUE(chunk->size() > 0);
        EXPECT_TRUE(chunk->GetValue(0, 0) == Value::INTEGER(1));
        count += chunk->size();
        if (!producer && !finish) {
          stream.Close();
          break;
        }
      }
      EXPECT_TRUE(stream.HasError() == (producer || finish));
      if (producer || finish) {
        EXPECT_TRUE(stream.GetErrorObject().Type() ==
                    ExceptionType::CONVERSION);
      }
      if (producer) {
        EXPECT_EQ(count, 0);
      } else {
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
    if (!finish) {
      ASSERT_TRUE(text_count == native_count);
      ASSERT_TRUE(ast_count == native_count);
    }
    connection.Query("SELECT 42")->ThrowIfError();
  }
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

TEST(SqlExportPlanCteLimitTest,
     RetainsUnprunedOffsetsThroughLIMITAndTopNCopies) {
  Connection connection;
  connection
    .Query(
      "CREATE TEMP TABLE offset_rows AS SELECT i::INTEGER AS i FROM "
      "range(245760) "
      "t(i)")
    ->ThrowIfError();
  connection.Query("CHECKPOINT")->ThrowIfError();
  connection.Query("INSERT INTO offset_rows VALUES (-1)")->ThrowIfError();
  connection.Query("SET disabled_optimizers='statistics_propagation'")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  for (idx_t offset : {idx_t(1), idx_t(122880), idx_t(200000)}) {
    auto sql = std::string("SELECT i FROM offset_rows ORDER BY i ") +
               (offset == 200000 ? "" : "LIMIT 1 ") + "OFFSET " +
               absl::StrCat(offset);
    SCOPED_TRACE(sql);
    auto original = OptimizeLogicalPlanExportQuery(connection, sql);
    for (bool use_copy : {false, true}) {
      auto copy = use_copy ? original->Copy() : nullptr;
      ASSERT_EQ(use_copy, copy != nullptr);
      auto& plan = copy ? *copy : *original;
      auto& get = downCast<LogicalGet>(
        *FindLogicalPlanExportOperator(plan, LogicalOperatorType::LOGICAL_GET));
      ASSERT_TRUE(get.row_group_order_options);
      ASSERT_TRUE(get.row_group_order_options->row_group_offset > 0);
      auto top_n =
        FindLogicalPlanExportOperator(plan, LogicalOperatorType::LOGICAL_TOP_N);
      auto limit =
        FindLogicalPlanExportOperator(plan, LogicalOperatorType::LOGICAL_LIMIT);
      ASSERT_TRUE((top_n || limit));
      ASSERT_TRUE(bool(top_n) == (offset != 200000));
      auto& retained = top_n ? downCast<LogicalTopN>(*top_n).unpruned_offset
                             : downCast<LogicalLimit>(*limit).unpruned_offset;
      ASSERT_TRUE(retained.IsValid());
      ASSERT_TRUE(retained.GetIndex() == offset);
      auto reduced =
        top_n ? downCast<LogicalTopN>(*top_n).offset
              : downCast<LogicalLimit>(*limit).offset_val.GetConstantValue();
      ASSERT_TRUE(reduced < offset);
      auto exported = LogicalPlanSQLExporter::Export(*connection.context, plan);
      ASSERT_TRUE(exported.IsSuccess());
      if (use_copy) {
        retained.SetInvalid();
        auto missing =
          LogicalPlanSQLExporter::Export(*connection.context, plan);
        ASSERT_TRUE(missing.HasError());
        ASSERT_TRUE(
          missing.GetIssues()[0].code ==
          LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
        ASSERT_TRUE(missing.GetIssues()[0].construct->identifier ==
                    "pruned_offset");
      }
    }
  }
  connection.Rollback();
}

}  // namespace duckdb::plan_test
