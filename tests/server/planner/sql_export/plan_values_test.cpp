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

#include <absl/strings/match.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/parser/statement/select.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/plan.hpp"
#include "tests/server/planner/sql_export/query.hpp"

namespace duckdb::plan_test {

using irs::utils::downCast;

static void RequireValuesEvaluationRejection(
  const LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>& result) {
  ASSERT_TRUE(result.HasError());
  ASSERT_TRUE(result.GetIssues()[0].code ==
              LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
  ASSERT_TRUE(result.GetIssues()[0].construct ==
              LogicalPlanVerificationConstructIdentity::ExportFeature(
                "values_expression_evaluation"));
}

static std::unique_ptr<LogicalExpressionGet> ValuesFromProjection(
  Connection& connection, const std::string& sql, idx_t row_count = 1) {
  auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
  auto& projection = downCast<LogicalProjection>(*plan);
  std::vector<std::vector<std::unique_ptr<Expression>>> rows;
  for (idx_t i = 0; i < row_count; i++) {
    std::vector<std::unique_ptr<Expression>> row;
    for (auto& expression : projection.expressions) {
      row.push_back(expression->Copy());
    }
    rows.push_back(std::move(row));
  }
  auto native = std::make_unique<LogicalExpressionGet>(
    TableIndex(1000), projection.types, std::move(rows));
  native->children.push_back(std::move(projection.children[0]));
  native->ResolveOperatorTypes();
  return native;
}

static void CheckValuesRoundTrip(Connection& connection,
                                 std::unique_ptr<LogicalOperator> native) {
  native->ResolveOperatorTypes();
  auto exported = LogicalPlanSQLExporter::Export(*connection.context, *native);
  SCOPED_TRACE(
    (exported.HasError() ? exported.GetIssues()[0].message : std::string()));
  ASSERT_TRUE(exported.IsSuccess());
  auto sql = exported.GetValue().query->ToString();
  SCOPED_TRACE(sql);
  auto direct =
    connection.Query(std::make_unique<LogicalPlanStatement>(std::move(native)));
  direct->ThrowIfError();
  connection.Rollback();
  auto generated = connection.Query(sql);
  auto statement = std::make_unique<SelectStatement>();
  statement->node = std::move(exported.GetValue().query);
  auto ast = connection.Query(std::move(statement));
  for (auto& result_ref :
       std::vector<std::reference_wrapper<QueryResult>>{*generated, *ast}) {
    auto& result = result_ref.get();
    result.ThrowIfError();
    ASSERT_TRUE(result.GetTypes() == direct->GetTypes());
    ASSERT_TRUE(SQLExportRows(result, false) == SQLExportRows(*direct, false));
  }
}

static bool AddValuesRows(std::unique_ptr<LogicalOperator>& op,
                          idx_t row_count) {
  if (op->type != LogicalOperatorType::LOGICAL_EXPRESSION_GET) {
    for (auto& child : op->children) {
      if (AddValuesRows(child, row_count)) {
        return true;
      }
    }
    return false;
  }
  auto& input = downCast<LogicalExpressionGet>(*op);
  if (input.expr_types.size() != 2) {
    return false;
  }
  auto table_index = input.table_index;
  input.table_index = TableIndex(1000000);
  std::vector<std::vector<std::unique_ptr<Expression>>> rows;
  for (idx_t i = 0; i < row_count; i++) {
    std::vector<std::unique_ptr<Expression>> row;
    for (idx_t column = 0; column < input.expr_types.size(); column++) {
      row.push_back(std::make_unique<BoundColumnRefExpression>(
        input.expr_types[column],
        ColumnBinding(input.table_index, ProjectionIndex(column))));
    }
    EXPECT_EQ(row.size(), 2);
    row[1] = PlanIntegerConstant(NumericCast<int32_t>(i));
    rows.push_back(std::move(row));
  }
  auto get = std::make_unique<LogicalExpressionGet>(
    table_index, input.expr_types, std::move(rows));
  get->children.push_back(std::move(op));
  op = std::move(get);
  return true;
}

TEST(SqlExportPlanValuesTest, RejectsEffectfulVALUESEvenWithEmptyInput) {
  Connection connection;
  connection.Query("CREATE SEQUENCE empty_values_guard")->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  auto values = ValuesFromProjection(
    connection,
    "SELECT x,nextval('empty_values_guard') FROM (VALUES(1),(2))t(x)");
  values->children[0] =
    std::make_unique<LogicalEmptyResult>(std::move(values->children[0]));
  values->ResolveOperatorTypes();
  RequireValuesEvaluationRejection(
    LogicalPlanSQLExporter::Export(*connection.context, *values));
  auto effect = connection.Query("SELECT currval('empty_values_guard')");
  ASSERT_TRUE(effect->HasError());
  ASSERT_TRUE(absl::StrContains(effect->GetError(),
                                "is not yet defined in this session"));
  connection.Rollback();
}

TEST(SqlExportPlanValuesTest, ChecksConsumersOfMultirowVALUES) {
  Connection connection;
  connection.Query("SET threads=1")->ThrowIfError();
  const std::string input = " FROM (VALUES (2,0),(NULL,1),(2,2),(1,3))t(x,r)";
  std::vector<std::string> queries{
    "SELECT x,r" + input,
    "SELECT x,r" + input + " WHERE x=0",
    "SELECT x,r" + input + " ORDER BY x,r LIMIT 2",
    "SELECT list_sort(list(x))" + input,
    "SELECT array_sort(list(x))" + input,
    "SELECT list_sort(list(x), 'DESC', 'NULLS FIRST')" + input,
    "SELECT length(list_sort(list(x)))" + input,
    "SELECT list(x ORDER BY x)" + input,
    "SELECT min(x),count(x)" + input,
    "SELECT r,min(x)" + input + " GROUP BY r",
    "SELECT r,list_sort(list(x))" + input + " GROUP BY r",
    "SELECT DISTINCT x,r" + input,
    "(SELECT x,r" + input + ") UNION ALL (SELECT 2,3)",
    "SELECT sum(x),sum(r)" + input + " JOIN (VALUES (1),(2))u(y) ON x=y",
    "SELECT sum(x),sum(r)" + input + " LEFT JOIN (VALUES (1),(2))u(y) ON x=y",
  };
  for (auto& query : queries) {
    SCOPED_TRACE(query);
    auto disabled = absl::StrContains(query, "list(x ORDER BY")
                      ? "aggregate_function_rewriter"
                      : "";
    connection.Query("SET disabled_optimizers='" + std::string(disabled) + "'")
      ->ThrowIfError();
    sdb::test::BeginStatement(*connection.context);
    auto native = OptimizeLogicalPlanExportQuery(connection, query);
    ASSERT_TRUE(AddValuesRows(native, 3));
    native->ResolveOperatorTypes();
    CheckValuesRoundTrip(connection, std::move(native));
  }
  connection.Query("SET disabled_optimizers=''")->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  auto rewritten = OptimizeLogicalPlanExportQuery(
    connection, "SELECT list(x ORDER BY x)" + input);
  ASSERT_TRUE(AddValuesRows(rewritten, 3));
  CheckValuesRoundTrip(connection, std::move(rewritten));
}

TEST(SqlExportPlanValuesTest, VerifiesUnorderedVALUESListCanonicalizers) {
  {
    SCOPED_TRACE("list_sort aliases");

    Connection connection;
    connection.Query("SET threads=1")->ThrowIfError();
    for (const auto& name : {"list_sort", "array_sort"}) {
      for (bool use_copy : {false, true}) {
        SCOPED_TRACE(name);
        SCOPED_TRACE(use_copy);
        sdb::test::BeginStatement(*connection.context);
        auto plan = OptimizeLogicalPlanExportQuery(
          connection, "SELECT " + std::string(name) +
                        "(list(x)) FROM (VALUES ('b',0),('B',1))t(x,r)");
        ASSERT_TRUE(AddValuesRows(plan, 3));
        plan->ResolveOperatorTypes();
        if (use_copy) {
          plan = plan->Copy();
          ASSERT_TRUE(plan);
          plan->ResolveOperatorTypes();
        }
        CheckValuesRoundTrip(connection, std::move(plan));
      }
    }
  }

  {
    SCOPED_TRACE("collation-equivalent payloads");

    Connection connection;
    connection.Query("SET threads=1")->ThrowIfError();
    connection.Query("SET SESSION default_collation='nocase'")->ThrowIfError();
    for (bool use_copy : {false, true}) {
      SCOPED_TRACE(use_copy);
      sdb::test::BeginStatement(*connection.context);
      auto plan = OptimizeLogicalPlanExportQuery(
        connection,
        "SELECT list_sort(list(x)) FROM (VALUES ('b',0),('B',1))t(x,r)");
      ASSERT_TRUE(AddValuesRows(plan, 3));
      plan->ResolveOperatorTypes();
      if (use_copy) {
        plan = plan->Copy();
        ASSERT_TRUE(plan);
        plan->ResolveOperatorTypes();
      }
      auto native_plan = plan->Copy();
      native_plan->ResolveOperatorTypes();
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *plan);
      auto direct = connection.Query(
        std::make_unique<LogicalPlanStatement>(std::move(native_plan)));
      direct->ThrowIfError();
      std::vector<Value> expected;
      for (idx_t i = 0; i < 3; i++) {
        expected.push_back(Value("b"));
        expected.push_back(Value("B"));
      }
      ASSERT_TRUE(Value::NotDistinctFrom(
        direct->Collection().GetValue(0, 0),
        Value::LIST(LogicalType::VARCHAR, std::move(expected))));
      connection.Rollback();
      SCOPED_TRACE((exported.HasError() ? exported.GetIssues()[0].message
                                        : std::string()));
      ASSERT_TRUE(exported.IsSuccess());
      auto text = exported.GetValue().query->ToString();
      auto generated = connection.Query(text);
      generated->ThrowIfError();
      ASSERT_TRUE(generated->GetTypes() == direct->GetTypes());
      auto statement = std::make_unique<SelectStatement>();
      statement->node = std::move(exported.GetValue().query);
      auto ast = connection.Query(std::move(statement));
      ast->ThrowIfError();
      ASSERT_TRUE(ast->GetTypes() == direct->GetTypes());
      for (auto result : {generated.get(), ast.get()}) {
        auto value = result->Collection().GetValue(0, 0);
        auto& values = ListValue::GetChildren(value);
        ASSERT_TRUE(values.size() == 6);
        ASSERT_TRUE(std::count(values.begin(), values.end(), Value("b")) == 3);
        ASSERT_TRUE(std::count(values.begin(), values.end(), Value("B")) == 3);
      }
    }
  }

  {
    SCOPED_TRACE("collation setting changes after binding");
    const std::string sql =
      "SELECT list_sort(list(x)) FROM (VALUES ('a',0),('B',1))t(x,r)";
    auto expected_value = [](bool bind_nocase, bool multirow_values) {
      std::vector<Value> expected;
      idx_t row_count = multirow_values ? 3 : 1;
      for (idx_t i = 0; i < row_count; i++) {
        if (bind_nocase) {
          expected.insert(expected.begin(), Value("a"));
          expected.push_back(Value("B"));
        } else {
          expected.insert(expected.begin(), Value("B"));
          expected.push_back(Value("a"));
        }
      }
      return Value::LIST(LogicalType::VARCHAR, std::move(expected));
    };

    {
      SCOPED_TRACE("bind data copy retains the sort key");
      for (bool bind_nocase : {false, true}) {
        for (bool multirow_values : {false, true}) {
          SCOPED_TRACE(bind_nocase);
          SCOPED_TRACE(multirow_values);

          Connection connection;
          connection
            .Query(
              bind_nocase
                ? "SET SESSION threads=1; SET SESSION "
                  "default_collation='nocase'"
                : "SET SESSION threads=1; SET SESSION default_collation=''")
            ->ThrowIfError();
          sdb::test::BeginStatement(*connection.context);
          auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
          if (multirow_values) {
            ASSERT_TRUE(AddValuesRows(plan, 3));
          }
          plan->ResolveOperatorTypes();
          connection
            .Query(bind_nocase ? "SET SESSION default_collation=''"
                               : "SET SESSION default_collation='nocase'")
            ->ThrowIfError();
          plan = plan->Copy();
          ASSERT_TRUE(plan);
          plan->ResolveOperatorTypes();
          connection.Query("SET SESSION enable_optimizer=false")
            ->ThrowIfError();
          auto direct = connection.Query(
            std::make_unique<LogicalPlanStatement>(std::move(plan)));
          connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
          direct->ThrowIfError();
          ASSERT_TRUE(Value::NotDistinctFrom(
            direct->Collection().GetValue(0, 0),
            expected_value(bind_nocase, multirow_values)));
          connection.Rollback();
        }
      }
    }

    {
      SCOPED_TRACE("export retains the bound sort key");
      for (bool bind_nocase : {false, true}) {
        for (bool use_copy : {false, true}) {
          SCOPED_TRACE(bind_nocase);
          SCOPED_TRACE(use_copy);

          Connection connection;
          connection
            .Query(
              bind_nocase
                ? "SET SESSION threads=1; SET SESSION "
                  "default_collation='nocase'"
                : "SET SESSION threads=1; SET SESSION default_collation=''")
            ->ThrowIfError();
          sdb::test::BeginStatement(*connection.context);
          auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
          ASSERT_TRUE(AddValuesRows(plan, 3));
          plan->ResolveOperatorTypes();
          if (use_copy) {
            plan = plan->Copy();
            ASSERT_TRUE(plan);
            plan->ResolveOperatorTypes();
          }
          connection
            .Query(bind_nocase ? "SET SESSION default_collation=''"
                               : "SET SESSION default_collation='nocase'")
            ->ThrowIfError();
          auto exported =
            LogicalPlanSQLExporter::Export(*connection.context, *plan);
          SCOPED_TRACE((exported.HasError() ? exported.GetIssues()[0].message
                                            : std::string()));
          ASSERT_TRUE(exported.IsSuccess());

          auto generated =
            connection.Query(exported.GetValue().query->ToString());
          generated->ThrowIfError();
          ASSERT_TRUE(
            Value::NotDistinctFrom(generated->Collection().GetValue(0, 0),
                                   expected_value(bind_nocase, true)));
          connection.Rollback();
        }
      }
    }
  }
}

TEST(SqlExportPlanValuesTest, RetainsUnusedVALUESFieldEvaluation) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto values = ValuesFromProjection(
    connection, "SELECT x,CAST(x AS INTEGER) FROM (VALUES('1'),('bad'))t(x)");
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.push_back(std::make_unique<BoundColumnRefExpression>(
    LogicalType::VARCHAR, ColumnBinding(TableIndex(1000), ProjectionIndex(0))));
  auto projection =
    PlanProjection(TableIndex(1001), std::move(values), std::move(expressions));
  RequireValuesEvaluationRejection(
    LogicalPlanSQLExporter::Export(*connection.context, *projection));
  auto direct = connection.Query(
    std::make_unique<LogicalPlanStatement>(std::move(projection)));
  ASSERT_TRUE(direct->HasError());
  connection.Rollback();
}

TEST(SqlExportPlanValuesTest, RejectsAThrowingLaterVALUESRowBelowLIMIT) {
  Connection connection;
  connection.Query("SET threads=1")->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  auto input = StringUtil::Repeat("(1),", STANDARD_VECTOR_SIZE / 2) + "(1)";
  auto values = ValuesFromProjection(
    connection,
    "SELECT x,error('VALUES row reached')::INTEGER FROM (VALUES " + input +
      ")t(x)",
    2);
  values->expressions[0][1] = values->expressions[0][0]->Copy();
  auto limit = std::make_unique<LogicalLimit>(BoundLimitNode::ConstantValue(1),
                                              BoundLimitNode());
  limit->children.push_back(std::move(values));
  limit->ResolveOperatorTypes();
  auto exported = LogicalPlanSQLExporter::Export(*connection.context, *limit);
  RequirePlanExportIssue(
    exported, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE,
    {LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
     {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0}}});
  ASSERT_TRUE(exported.GetIssues()[0].construct ==
              LogicalPlanVerificationConstructIdentity::ExportFeature(
                "values_expression_evaluation"));
  auto direct =
    connection.Query(std::make_unique<LogicalPlanStatement>(std::move(limit)));
  direct->ThrowIfError();
  ASSERT_TRUE(direct->RowCount() == 1);
  connection.Rollback();
}

}  // namespace duckdb::plan_test
