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
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/window_function.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/parser/statement/select.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/sample.hpp"
#include "server/planner/plan_verifier.hpp"
#include "server/planner/planner.hpp"
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/plan.hpp"
#include "tests/server/planner/sql_export/query.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb::plan_test {

using irs::utils::downCast;

static const Value& GetPlanIssueFact(const LogicalPlanVerificationIssue& issue,
                                     const std::string& name) {
  for (auto& fact : issue.facts) {
    if (fact.first == name) {
      return fact.second;
    }
  }
  throw InternalException("Missing logical plan SQL export issue fact");
}

static void SQLExportCompressionNameProbe(DataChunk& input, ExpressionState&,
                                          Vector& result) {
  result.Reference(Value::BIGINT(99), count_t(input.size()));
}

TEST(SqlExportPlanRelationsTest, IdentifiesRejectedOutputTypes) {
  Connection connection;

  {
    SCOPED_TRACE("unrepresentable output");
    LogicalType type = LogicalType::POINTER;
    auto plan = std::make_unique<LogicalEmptyResult>(
      std::vector<LogicalType>{type}, std::vector<ColumnBinding>{ColumnBinding(
                                        TableIndex(1), ProjectionIndex(0))});
    plan->ResolveOperatorTypes();
    auto result = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    RequirePlanExportIssue(
      result, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
    auto& issue = result.GetIssues()[0];
    ASSERT_TRUE(
      issue.construct ==
      LogicalPlanVerificationConstructIdentity::ExportFeature("output_type"));
    ASSERT_TRUE(GetPlanIssueFact(issue, "column_index") == Value::UBIGINT(0));
    ASSERT_TRUE(GetPlanIssueFact(issue, "logical_type") ==
                Value(type.ToString()));
    ASSERT_TRUE(GetPlanIssueFact(issue, "varchar_collations") ==
                Value(SQLExportHelpers::TypeCollationSignature(type)));
  }
}

TEST(SqlExportPlanRelationsTest, PreservesIdentitiesThroughPlanCopies) {
  std::unique_ptr<QueryNode> owned_query;
  {
    Connection connection;
    sdb::test::BeginStatement(*connection.context);
    auto plan = OptimizeLogicalPlanExportQuery(
      connection, "SELECT abs(i) FROM (VALUES (-7), (2)) t(i)");
    ASSERT_TRUE(plan->type == LogicalOperatorType::LOGICAL_PROJECTION);
    ASSERT_TRUE(plan->expressions[0]->GetExpressionClass() ==
                ExpressionClass::BOUND_FUNCTION);
    auto expression_copy = plan->expressions[0]->Copy();
    plan->expressions[0] = std::move(expression_copy);
    auto live = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(live.IsSuccess());
    owned_query = live.GetValue().query->Copy();
    auto restored = plan->Copy();
    auto copied =
      LogicalPlanSQLExporter::Export(*connection.context, *restored);
    ASSERT_TRUE(copied.IsSuccess());
    connection.Query(copied.GetValue().query->ToString())->ThrowIfError();
    EXPECT_FALSE(LogicalPlanVerifier::VerifyAlways(*plan).HasError());
    ASSERT_TRUE(
      LogicalPlanSQLExporter::Export(*connection.context, *plan).IsSuccess());
    connection.Rollback();
  }

  Connection receiving_connection;
  auto result = receiving_connection.Query(owned_query->ToString());
  ASSERT_FALSE(result->HasError());
  ASSERT_TRUE(result->GetTypes() ==
              std::vector<LogicalType>{LogicalType::INTEGER});
  ASSERT_TRUE(result->Collection().GetValue(0, 0) == Value::INTEGER(7));
  ASSERT_TRUE(result->Collection().GetValue(0, 1) == Value::INTEGER(2));
}

TEST(SqlExportPlanRelationsTest,
     LogicalPlanFieldTypesFollowExpressionSQLTypeAdmission) {
  auto types = LogicalType::AllTypes();
  types.push_back(LogicalType::SQLNULL);
  types.push_back(LogicalType::POINTER);
  types.push_back(LogicalType::ANY);
  const ColumnBinding binding(TableIndex(74), ProjectionIndex(0));
  for (auto& type : types) {
    for (auto& candidate :
         std::vector<LogicalType>{type, LogicalType::LIST(type)}) {
      SCOPED_TRACE(static_cast<uint32_t>(type.id()));
      BoundColumnRefExpression expression(candidate, binding);
      BoundExpressionSQLExportContext context;
      context.resolve_binding =
        [&](const ColumnBinding&) -> std::optional<ResolvedSQLColumnReference> {
        return ResolvedSQLColumnReference{{Identifier("c0")}, candidate};
      };
      auto expression_result =
        BoundExpressionSQLExporter::Export(expression, context);
      auto source = std::make_unique<LogicalEmptyResult>(
        std::vector<LogicalType>{candidate},
        std::vector<ColumnBinding>{binding});
      std::vector<std::unique_ptr<Expression>> expressions;
      expressions.push_back(expression.Copy());
      auto plan = PlanProjection(TableIndex(75), std::move(source),
                                 std::move(expressions));
      auto verification = LogicalPlanVerifier::VerifyAlways(*plan);
      ASSERT_EQ(verification.IsSuccess(), candidate.IsComplete());
      if (verification.HasError()) {
        ASSERT_FALSE(expression_result.IsSuccess());
        continue;
      }
      auto fields = LogicalPlanSQLExportHelpers::CreateFields(*plan, {});
      ASSERT_TRUE(fields.IsValid());
      ASSERT_EQ(fields.IsSuccess(), expression_result.IsSuccess());
    }
  }
}

TEST(SqlExportPlanRelationsTest, AppliesRequestedOutputNames) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto plan =
    OptimizeLogicalPlanExportQuery(connection, "SELECT 1 AS a, 2 AS b");
  LogicalPlanSQLExportOptions options;
  options.output_names = std::vector<Identifier>{"same", "same"};
  auto exported =
    LogicalPlanSQLExporter::Export(*connection.context, *plan, options);
  ASSERT_TRUE(exported.IsSuccess());
  auto result = connection.Query(exported.GetValue().query->ToString());
  result->ThrowIfError();
  ASSERT_TRUE((result->GetNames() == std::vector<Identifier>{"same", "same"}));
  ASSERT_TRUE(
    (result->GetTypes() ==
     std::vector<LogicalType>{LogicalType::INTEGER, LogicalType::INTEGER}));
  test::CheckColumn(*result, 0, {1});
  test::CheckColumn(*result, 1, {2});

  connection.Rollback();
  connection.Query("CREATE TEMP TABLE explain_names(i INTEGER)")
    ->ThrowIfError();
  connection.Query("SET SESSION explain_output_format='CLI'")->ThrowIfError();
  auto prepared = connection.Prepare(
    "EXPLAIN (SQL) SELECT i AS \"same name\", i::BIGINT AS \"same name\" FROM "
    "explain_names");
  ASSERT_TRUE(!prepared->HasError());
  std::vector<Value> parameters;
  auto execute_explain = [&] { return prepared->Execute(parameters); };
  auto first = execute_explain();
  first->ThrowIfError();
  ASSERT_TRUE((first->GetNames() ==
               std::vector<Identifier>{"explain_key", "explain_value"}));
  ASSERT_TRUE(
    (first->GetTypes() ==
     std::vector<LogicalType>{LogicalType::VARCHAR, LogicalType::VARCHAR}));
  ASSERT_TRUE(first->RowCount() == 1);
  ASSERT_TRUE(first->Collection().GetValue(0, 0) == Value("sql"));
  auto sql = first->Collection().GetValue(1, 0).GetValue<std::string>();
  auto explained = connection.Query(sql);
  explained->ThrowIfError();
  ASSERT_TRUE((explained->GetNames() ==
               std::vector<Identifier>{"same name", "same name"}));
  ASSERT_TRUE(
    (explained->GetTypes() ==
     std::vector<LogicalType>{LogicalType::INTEGER, LogicalType::BIGINT}));
  auto repeated = execute_explain();
  repeated->ThrowIfError();
  ASSERT_TRUE(repeated->Collection().GetValue(1, 0) == Value(sql));
  connection.Query("DROP TABLE explain_names")->ThrowIfError();
  ASSERT_TRUE(execute_explain()->HasError());
  connection.Query("CREATE TEMP TABLE explain_names(i VARCHAR)")
    ->ThrowIfError();
  auto rebound = execute_explain();
  rebound->ThrowIfError();
  auto rebound_query = connection.Query(
    rebound->Collection().GetValue(1, 0).GetValue<std::string>());
  rebound_query->ThrowIfError();
  ASSERT_TRUE(
    (rebound_query->GetTypes() ==
     std::vector<LogicalType>{LogicalType::VARCHAR, LogicalType::BIGINT}));
  Parser parser(*connection.context);
  parser.ParseQuery("EXPLAIN (SQL) SELECT 42");
  auto copied = parser.statements[0]->Copy();
  ASSERT_TRUE(copied->ToString() == "EXPLAIN (SQL) SELECT 42");
}

TEST(SqlExportPlanRelationsTest, PreservesEmptyFilterProjectionMaps) {
  Connection connection;
  connection
    .Query(
      "CREATE TEMP TABLE filter_input(x INTEGER,y VARCHAR,z INTEGER);"
      "INSERT INTO filter_input VALUES(1,'a',10),(2,'b',20),(3,NULL,30)")
    ->ThrowIfError();
  for (auto projection : std::vector<std::vector<ProjectionIndex>>{
         {},
         {ProjectionIndex(2), ProjectionIndex(0)},
         {ProjectionIndex(1), ProjectionIndex(1), ProjectionIndex(0)}}) {
    sdb::test::BeginStatement(*connection.context);
    auto filter = std::make_unique<LogicalFilter>();
    filter->children.push_back(OptimizeLogicalPlanExportQuery(
      connection, "SELECT * FROM filter_input WHERE x>1"));
    filter->projection_map = projection;
    filter->ResolveOperatorTypes();
    auto exported =
      LogicalPlanSQLExporter::Export(*connection.context, *filter);
    ASSERT_TRUE(exported.IsSuccess());
    auto copied = filter->Copy();
    auto copied_export =
      LogicalPlanSQLExporter::Export(*connection.context, *copied);
    ASSERT_TRUE(copied_export.IsSuccess());
    auto text = exported.GetValue().query->ToString();
    ASSERT_TRUE(text == copied_export.GetValue().query->ToString());
    connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
    auto native = connection.Query(
      std::make_unique<LogicalPlanStatement>(std::move(filter)));
    native->ThrowIfError();
    ASSERT_TRUE(native->RowCount() == 2);
    connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
    auto generated = connection.Query(text);
    generated->ThrowIfError();
    ASSERT_TRUE(generated->GetTypes() == native->GetTypes());
    ASSERT_TRUE(SQLExportRows(*generated, true) ==
                SQLExportRows(*native, true));
    auto statement = std::make_unique<SelectStatement>();
    statement->node = std::move(exported.GetValue().query);
    auto ast = connection.Query(std::move(statement));
    ast->ThrowIfError();
    ASSERT_TRUE(ast->GetTypes() == native->GetTypes());
    ASSERT_TRUE(SQLExportRows(*ast, true) == SQLExportRows(*native, true));
    connection.Rollback();
  }
}

TEST(SqlExportPlanRelationsTest,
     WindowSQLRangeOriginsSurviveCopiesAndOptionalSerializationFields) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  const std::vector<std::string> queries{
    "SELECT count(*) OVER (ORDER BY x RANGE BETWEEN 0 PRECEDING AND CURRENT "
    "ROW) FROM (VALUES (1),(2)) t(x)",
    "SELECT count(*) OVER (ORDER BY x RANGE BETWEEN INTERVAL 1 DAY PRECEDING "
    "AND CURRENT ROW) "
    "FROM (VALUES (DATE '2024-02-28'),(DATE '2024-02-29')) t(x)",
    "SELECT count(*) OVER (ORDER BY CAST(x AS TIMESTAMP) RANGE BETWEEN "
    "INTERVAL 1 DAY PRECEDING AND CURRENT ROW) "
    "FROM (VALUES (DATE '2024-02-28'),(DATE '2024-02-29')) t(x)",
    "SELECT count(*) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT "
    "ROW) FROM (VALUES (1),(2)) t(x)"};
  const std::vector<LogicalType> order_types{
    LogicalType::INTEGER, LogicalType::DATE, LogicalType::TIMESTAMP,
    LogicalType::INTEGER};
  for (idx_t i = 0; i < queries.size(); i++) {
    for (idx_t route = 0; route < 3; route++) {
      SCOPED_TRACE(i);
      SCOPED_TRACE(route);
      auto plan = OptimizeLogicalPlanExportQuery(connection, queries[i]);
      auto op = FindLogicalPlanExportOperator(
        *plan, LogicalOperatorType::LOGICAL_WINDOW);
      ASSERT_TRUE(op);
      if (route == 1) {
        op->expressions[0] = op->expressions[0]->Copy();
      } else if (route == 2) {
        plan = plan->Copy();
        op = FindLogicalPlanExportOperator(*plan,
                                           LogicalOperatorType::LOGICAL_WINDOW);
      }
      auto& window = downCast<BoundWindowExpression>(*op->expressions[0]);
      ASSERT_TRUE(window.SQLRangeOrderType() == order_types[i]);
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *plan);
      ASSERT_TRUE(exported.IsSuccess());
      window.RetainSQLRange(nullptr, nullptr, LogicalType::INVALID);
      window.SQLRangeStartBoundaryMutable().reset();
      window.SQLRangeEndBoundaryMutable().reset();
      window.SQLRangeOrderCastsMutable().clear();
      auto legacy = plan->Copy();
      auto without_origin =
        LogicalPlanSQLExporter::Export(*connection.context, *legacy);
      ASSERT_TRUE(without_origin.HasError());
      ASSERT_TRUE(without_origin.GetIssues()[0].construct->identifier ==
                  "window_range_offset");
    }
  }
  connection.Rollback();
}

TEST(SqlExportPlanRelationsTest,
     WindowSQLExportRejectsUnrelatedRANGEEndpoints) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto plan = OptimizeLogicalPlanExportQuery(
    connection,
    "SELECT sum(x) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) "
    "FROM (VALUES (1),(2),(4)) t(x)");
  auto op =
    FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_WINDOW);
  ASSERT_TRUE(op);
  auto& window = downCast<BoundWindowExpression>(*op->expressions[0]);
  auto endpoint = window.StartExpr()->Copy();
  for (bool missing_offset : {false, true}) {
    window.StartExprMutable() = endpoint->Copy();
    auto& arithmetic =
      downCast<BoundFunctionExpression>(*window.StartExprMutable());
    if (missing_offset) {
      window.StartExprMutable() = window.OrderBy()[0].expression->Copy();
    } else {
      arithmetic.GetChildrenMutable()[0] =
        std::make_unique<BoundConstantExpression>(Value::INTEGER(100));
    }
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(exported.HasError());
    ASSERT_TRUE(exported.GetIssues()[0].code ==
                LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
    ASSERT_TRUE(exported.GetIssues()[0].construct->identifier ==
                "window_range_offset");
  }
  for (idx_t recovery = 0; recovery < 2; recovery++) {
    window.StartExprMutable() = endpoint->Copy();
    auto& function =
      downCast<BoundFunctionExpression>(*window.StartExprMutable())
        .FunctionMutable();
    auto definition =
      std::make_shared<ScalarFunction>(*function.GetDefinition());
    if (recovery == 0) {
      definition->SetUnbindCallback(
        [](FunctionUnbindInput&) -> std::unique_ptr<ParsedExpression> {
          return nullptr;
        });

    } else {
      definition->GetProperties().SetRequiresExpressionNames(true);
    }
    function.SetDefinition(std::move(definition));
    ASSERT_TRUE(
      LogicalPlanSQLExporter::Export(*connection.context, *plan).HasError());
  }
  window.StartExprMutable() = endpoint->Copy();
  window.OrderByMutable()[0].type = OrderType::DESCENDING;
  ASSERT_TRUE(
    LogicalPlanSQLExporter::Export(*connection.context, *plan).HasError());
  window.OrderByMutable()[0].type = OrderType::ASCENDING;
  window.WindowStartMutable() = WindowBoundary::EXPR_FOLLOWING_RANGE;
  ASSERT_TRUE(
    LogicalPlanSQLExporter::Export(*connection.context, *plan).HasError());
  window.WindowStartMutable() = WindowBoundary::EXPR_PRECEDING_RANGE;
  downCast<BoundFunctionExpression>(*window.StartExprMutable())
    .GetChildrenMutable()[1] =
    std::make_unique<BoundConstantExpression>(Value::INTEGER(2));
  auto changed = LogicalPlanSQLExporter::Export(*connection.context, *plan);
  ASSERT_TRUE(changed.IsSuccess());
  auto generated = connection.Query(changed.GetValue().query->ToString());
  auto original = connection.Query(
    "SELECT sum(x) OVER (ORDER BY x RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) "
    "FROM (VALUES (1),(2),(4)) t(x)");
  generated->ThrowIfError();
  original->ThrowIfError();
  ASSERT_TRUE(SQLExportRows(*generated, false) ==
              SQLExportRows(*original, false));
  connection.Rollback();
}

TEST(SqlExportPlanRelationsTest,
     WindowSQLExportRetainsLogicalSignaturesAndContextBoundaries) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto plan = OptimizeLogicalPlanExportQuery(
    connection, "SELECT lead(x) OVER (ORDER BY x) FROM (VALUES(1),(2))t(x)");
  auto op =
    FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_WINDOW);
  ASSERT_TRUE(op);
  auto& window = downCast<BoundWindowExpression>(*op->expressions[0]);
  auto& function = *window.WindowFunctionMutable();
  const std::vector<LogicalType> arguments{
    LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::INTEGER};
  ASSERT_TRUE(function.GetLogicalArguments() == arguments);
  ASSERT_TRUE(function.GetLogicalReturnType() == LogicalType::INTEGER);
  auto copy = plan->Copy();
  auto copied_op =
    FindLogicalPlanExportOperator(*copy, LogicalOperatorType::LOGICAL_WINDOW);
  ASSERT_TRUE(copied_op);
  auto& copied = *downCast<BoundWindowExpression>(*copied_op->expressions[0])
                    .WindowFunction();
  ASSERT_TRUE(copied.GetLogicalArguments() == arguments);
  ASSERT_TRUE(copied.GetLogicalReturnType() == LogicalType::INTEGER);
  auto binding =
    downCast<BoundColumnRefExpression>(*window.GetChildren()[0]).Binding();
  BoundExpressionSQLExportContext context;
  context.resolve_binding = [binding](const ColumnBinding& candidate)
    -> std::optional<ResolvedSQLColumnReference> {
    if (candidate == binding) {
      return ResolvedSQLColumnReference{{Identifier("x")},
                                        LogicalType::INTEGER};
    }
    return {};
  };
  auto standalone = BoundExpressionSQLExporter::Export(window, context);
  ASSERT_TRUE(standalone.HasError());
  ASSERT_TRUE(standalone.GetIssues()[0].code ==
              LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPRESSION);
  LogicalPlanVerificationPath path;
  path.components.push_back(
    {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0});
  auto exported =
    BoundExpressionSQLExporter::ExportWindowAtPath(window, context, path);
  ASSERT_TRUE(exported.IsSuccess());
  auto text = exported.GetValue()->ToString();
  auto result =
    connection.Query("SELECT " + text + " FROM (VALUES(1),(2))t(x)");
  result->ThrowIfError();
  test::CheckColumn(*result, 0, {2, Value()});
  connection.Rollback();
}

TEST(SqlExportPlanRelationsTest,
     CopiedUNIONSQLOutlivesItsPlanAndOriginalExportedAST) {
  Connection connection;
  connection.Query("SET threads=1; CREATE OR REPLACE SEQUENCE seq")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  auto plan = OptimizeLogicalPlanExportQuery(
    connection,
    "SELECT x,nextval('seq') y FROM (SELECT nextval('seq') x FROM range(2) "
    "UNION ALL SELECT 0 WHERE false LIMIT 1)t");
  auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
  ASSERT_TRUE(exported.IsSuccess());
  auto statement = std::make_unique<SelectStatement>();
  statement->node = exported.GetValue().query->Copy();
  plan.reset();
  exported.GetValue().query.reset();
  auto result = connection.Query(std::move(statement));
  result->ThrowIfError();
  ASSERT_TRUE(result->RowCount() == 1);
  ASSERT_TRUE(result->Collection().GetValue(0, 0) == Value::BIGINT(1));
  ASSERT_TRUE(result->Collection().GetValue(1, 0) == Value::BIGINT(3));
  connection.Rollback();
}

TEST(SqlExportPlanRelationsTest, RejectsNonrepeatableSeededSampling) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto plan = OptimizeLogicalPlanExportQuery(
    connection, "SELECT * FROM range(10000) USING SAMPLE 31 (reservoir,42)");
  auto sample_op =
    FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_SAMPLE);
  ASSERT_TRUE(sample_op);
  auto& sample = downCast<LogicalSample>(*sample_op);
  sample.sample_options->repeatable = false;
  for (bool use_copy : {false, true}) {
    SCOPED_TRACE(use_copy);
    auto copy = use_copy ? sample.Copy() : nullptr;
    ASSERT_EQ(use_copy, copy != nullptr);
    auto exported = LogicalPlanSQLExporter::Export(*connection.context,
                                                   copy ? *copy : sample);
    ASSERT_TRUE(exported.HasError());
    ASSERT_TRUE(exported.IsValid());
    ASSERT_TRUE(exported.GetIssues()[0].phase ==
                LogicalPlanVerificationPhase::PLAN_EXPORT);
    ASSERT_TRUE(exported.GetIssues()[0].code ==
                LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
    ASSERT_TRUE(exported.GetIssues()[0].construct ==
                LogicalPlanVerificationConstructIdentity::ExportFeature(
                  "sample_repeatability"));
  }
  connection.Rollback();
}

TEST(SqlExportPlanRelationsTest, DiscardsExtractedScanOrderHints) {
  Connection connection;
  connection
    .Query("CREATE TEMP TABLE sample_source AS SELECT i FROM range(10000) t(i)")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);

  auto ordered_plan = OptimizeLogicalPlanExportQuery(
    connection, "SELECT i FROM sample_source ORDER BY i DESC LIMIT 5");
  auto& ordered_get = downCast<LogicalGet>(*FindLogicalPlanExportOperator(
    *ordered_plan, LogicalOperatorType::LOGICAL_GET));
  ASSERT_TRUE(ordered_get.row_group_order_options);
  for (bool use_copy : {false, true}) {
    auto copy = use_copy ? ordered_get.Copy() : nullptr;
    ASSERT_EQ(use_copy, copy != nullptr);
    auto ordered_export = LogicalPlanSQLExporter::Export(
      *connection.context, copy ? *copy : ordered_get);
    SCOPED_TRACE((ordered_export.HasError()
                    ? ordered_export.GetIssues()[0].message
                    : std::string()));
    ASSERT_TRUE(ordered_export.IsSuccess());
    auto expected = connection.Query("SELECT i FROM sample_source");
    auto actual = connection.Query(ordered_export.GetValue().query->ToString());
    expected->ThrowIfError();
    actual->ThrowIfError();
    ASSERT_TRUE(SQLExportRows(*actual, true) == SQLExportRows(*expected, true));
  }
  connection.Rollback();
}

TEST(SqlExportPlanRelationsTest, RetainsSamplingErrorsAndPartialConsumption) {
  for (const auto& clause :
       {"31 (reservoir,42)", "50% (bernoulli,42)", "50% (system,42)"}) {
    std::vector<std::string> kept_rows;
    for (idx_t consumption = 0; consumption < 3; consumption++) {
      for (bool late_error : {false, true}) {
        auto sql =
          std::string("SELECT * FROM (SELECT i,nextval('seq') v,") +
          (late_error
             ? "CASE WHEN i<8192 THEN i ELSE error('sample input reached') END"
             : "i") +
          " e FROM range(10000)t(i)) USING SAMPLE " + clause +
          (consumption == 1 ? " LIMIT 1" : "");
        std::vector<std::string> expected_rows;
        Value expected_sequence;
        bool expected_error = false;
        for (auto route : {0, 3, 4}) {
          if (route == 4 && (consumption != 0 || late_error)) {
            continue;
          }
          SCOPED_TRACE(clause);
          SCOPED_TRACE(consumption);
          SCOPED_TRACE(late_error);
          SCOPED_TRACE(route);

          Connection connection;
          connection
            .Query(
              "SET GLOBAL threads=1; "
              "SET max_streaming_buffer_size='1b'; CREATE OR REPLACE SEQUENCE "
              "seq")
            ->ThrowIfError();
          sdb::test::BeginStatement(*connection.context);
          auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
          auto exported =
            LogicalPlanSQLExporter::Export(*connection.context, *plan);
          ASSERT_TRUE(exported.IsSuccess());
          QueryParameters parameters;
          parameters.result_eagerness = ResultEagerness::AUTO;
          std::unique_ptr<QueryResult> result;
          if (route == 0) {
            result = connection.Submit(sql, parameters);
          } else if (route == 3) {
            result = connection.Submit(exported.GetValue().query->ToString(),
                                       parameters);
          } else {
            auto statement = std::make_unique<SelectStatement>();
            statement->node = std::move(exported.GetValue().query);
            result = connection.Submit(std::move(statement), parameters);
          }
          std::unique_ptr<QueryResultStream<>> stream;
          if (!result->HasError()) {
            stream = std::make_unique<QueryResultStream<>>(std::move(result));
          }
          std::vector<std::string> rows;
          while (stream && !stream->HasError()) {
            auto chunk = stream->Fetch();
            if (!chunk) {
              break;
            }
            for (idx_t row = 0; row < chunk->size(); row++) {
              rows.push_back(chunk->GetValue(0, row).ToString() + ":" +
                             chunk->GetValue(1, row).ToString() + ":" +
                             chunk->GetValue(2, row).ToString());
            }
            if (consumption == 2) {
              break;
            }
          }
          auto has_error = (stream ? stream->HasError() : result->HasError());
          if (has_error) {
            ASSERT_TRUE(late_error);
            ASSERT_TRUE(absl::StrContains(
              (stream ? stream->GetError() : result->GetError()),
              "sample input reached"));
          }
          stream.reset();
          result.reset();
          connection.Rollback();
          auto sequence = connection.Query("SELECT currval('seq')");
          sequence->ThrowIfError();
          auto prefix_only =
            consumption == 2 || (consumption == 0 && late_error);
          if (prefix_only) {
            ASSERT_TRUE(rows.size() <= kept_rows.size());
            ASSERT_TRUE(std::vector<std::string>(
                          kept_rows.begin(), kept_rows.begin() + rows.size()) ==
                        rows);
          }
          if (route == 0) {
            if (consumption == 0 && !late_error) {
              kept_rows = rows;
            }
            expected_rows = std::move(rows);
            expected_sequence = sequence->Collection().GetValue(0, 0);
            expected_error = has_error;
          } else {
            if (!prefix_only) {
              ASSERT_TRUE(rows == expected_rows);
            }
            if (consumption != 2) {
              ASSERT_TRUE(has_error == expected_error);
              ASSERT_TRUE(sequence->Collection().GetValue(0, 0) ==
                          expected_sequence);
            }
          }
        }
      }
    }
  }
}

void RegisterCompressionNames(BuiltinFunctions& loader) {
  for (auto name : {"__internal_compress_integral_probe",
                    "__internal_decompress_integral_probe"}) {
    loader.AddFunction(ScalarFunction(name, {LogicalType::BIGINT},
                                      LogicalType::BIGINT,
                                      SQLExportCompressionNameProbe));
  }
}
SDB_TEST_FUNCTIONS kCompressionNames{"compression names",
                                     &RegisterCompressionNames};

TEST(SqlExportPlanRelationsTest,
     PreservesOrdinaryFunctionsWithCompressionLikeNames) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  for (auto name : {"__internal_compress_integral_probe",
                    "__internal_decompress_integral_probe"}) {
    for (bool binary_copy : {false, true}) {
      SCOPED_TRACE(name);
      SCOPED_TRACE(binary_copy);
      auto sql = std::string("SELECT ") + name + "(i) FROM range(2)t(i)";
      auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
      if (binary_copy) {
        plan = plan->Copy();
      }
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *plan);
      SCOPED_TRACE((exported.HasError() ? exported.GetIssues()[0].message
                                        : std::string()));
      ASSERT_TRUE(exported.IsSuccess());
      auto generated_sql = exported.GetValue().query->ToString();
      ASSERT_TRUE(absl::StrContains(generated_sql, name));
      auto direct = connection.Query(sql);
      auto generated = connection.Query(generated_sql);
      direct->ThrowIfError();
      generated->ThrowIfError();
      test::CheckColumn(*direct, 0, {99, 99});
      ASSERT_TRUE(generated->GetTypes() == direct->GetTypes());
      ASSERT_TRUE(SQLExportRows(*generated, true) ==
                  SQLExportRows(*direct, true));
    }
  }
  connection.Rollback();
}

}  // namespace duckdb::plan_test
