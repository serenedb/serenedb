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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/remove_unused_columns.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/planner.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/plan.hpp"
#include "tests/server/planner/sql_export/query.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb::plan_test {

using irs::utils::downCast;

static std::unique_ptr<LogicalOperator>
OptimizeLogicalPlanExportQueryWithRepeatedPruning(Connection& connection,
                                                  const std::string& query) {
  Parser parser(*connection.context);
  parser.ParseQuery(query);
  EXPECT_EQ(parser.statements.size(), 1);
  Planner planner(*connection.context);
  planner.CreatePlan(std::move(parser.statements[0]));
  Optimizer optimizer(*planner.binder, *connection.context);
  auto plan = optimizer.Optimize(std::move(planner.plan));
  RemoveUnusedColumns remove_unused_columns(optimizer);
  remove_unused_columns.VisitOperator(plan);
  plan->ResolveOperatorTypes();
  return plan;
}

TEST(SqlExportPlanSourcesTest, RejectsOpaqueTableSources) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);

  {
    SCOPED_TRACE("opaque source");
    auto plan =
      OptimizeLogicalPlanExportQuery(connection, "SELECT * FROM range(1)");
    auto get =
      FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_GET);
    ASSERT_TRUE(get);
    downCast<LogicalGet>(*get).function.to_sql =
      [](ClientContext&, const LogicalGet&) -> TableFunctionToSQLResult {
      return {nullptr, "test_opaque"};
    };
    auto result = LogicalPlanSQLExporter::Export(*connection.context, *get);
    RequirePlanExportIssue(
      result, LogicalPlanVerificationIssueCode::UNSUPPORTED_SOURCE);
    auto& issue = result.GetIssues()[0];
    ASSERT_TRUE(issue.construct->function->name == "range");
    ASSERT_TRUE(issue.facts.size() == 1);
    ASSERT_TRUE((issue.facts[0] ==
                 std::pair<std::string, Value>{"guard", Value("test_opaque")}));
  }
  {
    SCOPED_TRACE("process-local binding input");
    auto plan =
      OptimizeLogicalPlanExportQuery(connection, "SELECT * FROM range(1)");
    auto get =
      FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_GET);
    ASSERT_TRUE(get);
    downCast<LogicalGet>(*get).bind_info =
      std::make_shared<TableFunctionInfo>();
    auto result = LogicalPlanSQLExporter::Export(*connection.context, *get);
    RequirePlanExportIssue(
      result, LogicalPlanVerificationIssueCode::UNSUPPORTED_SOURCE);
    ASSERT_TRUE(
      ((result.GetIssues()[0].facts[0] ==
        std::pair<std::string, Value>{"guard", Value("process_local_input")})));
  }
  {
    SCOPED_TRACE("retained invocation and absent callback");
    auto plan = OptimizeLogicalPlanExportQuery(
      connection, "SELECT sum(x) FROM range(10) t(x)");
    auto get =
      FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_GET);
    ASSERT_TRUE(get);
    auto parameters = downCast<LogicalGet>(*get).parameters;
    auto copy = plan->Copy();
    auto copied_get =
      FindLogicalPlanExportOperator(*copy, LogicalOperatorType::LOGICAL_GET);
    ASSERT_TRUE(copied_get);
    ASSERT_TRUE(downCast<LogicalGet>(*copied_get).parameters == parameters);
    ASSERT_TRUE(
      LogicalPlanSQLExporter::Export(*connection.context, *copy).IsSuccess());
    downCast<LogicalGet>(*copied_get).function.to_sql = nullptr;
    ASSERT_TRUE(
      LogicalPlanSQLExporter::Export(*connection.context, *copy).IsSuccess());
  }
  connection.Rollback();
}

void RegisterWrappers(BuiltinFunctions& loader) {
  auto register_wrapper = [&](const Identifier& original,
                              const Identifier& name,
                              const LogicalType& argument) {
    auto& entry = loader.GetTableFunction(original.GetIdentifierName());
    auto& functions = entry.functions.functions;
    auto found = std::ranges::find_if(functions, [&](auto& fn) {
      auto& sig = fn->GetSignature();
      return sig.GetParameterCount() >= 1 &&
             sig.GetParameter(0).GetType() == argument &&
             (argument == LogicalType::VARCHAR || sig.GetParameterCount() == 1);
    });
    ASSERT_NE(found, functions.end());
    auto function = **found;
    function.SetName(name);
    function.to_sql = [](ClientContext&,
                         const LogicalGet& get) -> TableFunctionToSQLResult {
      std::vector<std::unique_ptr<ParsedExpression>> arguments;
      for (auto& parameter : get.parameters) {
        arguments.push_back(ConstantExpression::FromValue(parameter));
      }
      for (auto& parameter : get.named_parameters) {
        arguments.push_back(std::make_unique<ComparisonExpression>(
          ExpressionType::COMPARE_EQUAL,
          std::make_unique<ColumnRefExpression>(parameter.first),
          ConstantExpression::FromValue(parameter.second)));
      }
      auto source = std::make_unique<TableFunctionRef>();
      source->function = std::make_unique<FunctionExpression>(
        get.function.GetName(), std::move(arguments));
      return {std::move(source), {}};
    };
    loader.AddFunction(std::move(function));
  };
  register_wrapper("range", "export_wrapped_range", LogicalType::BIGINT);
  register_wrapper("read_parquet", "export_wrapped_parquet",
                   LogicalType::VARCHAR);
}
SDB_TEST_FUNCTIONS kWrappers{"sql export wrappers", &RegisterWrappers};
static std::string ExportPath(std::string_view suffix) {
  return absl::StrCat(testing::TempDir(), "/sql_export_", getpid(), "_",
                      suffix);
}
TEST(SqlExportPlanSourcesTest,
     SourceSQLCallbacksPreserveCentrallyAppliedScanModifiers) {
  Connection connection;
  auto directory = ExportPath("wrapper");
  auto cleanup =
    absl::MakeCleanup([&] { std::filesystem::remove_all(directory); });
  for (int scenario : {0, 1, 2}) {
    SCOPED_TRACE(scenario);
    std::string sql;
    bool ordinal = false;
    bool file_filter = false;
    if (scenario == 0) {
      sql = "SELECT * FROM export_wrapped_range(3)";
    } else if (scenario == 1) {
      sql = "SELECT * FROM export_wrapped_range(3) WITH ORDINALITY";
      ordinal = true;
    } else {
      std::filesystem::create_directory(directory);
      connection
        .Query("COPY (SELECT 1 id) TO '" + directory +
               "/a.parquet' (FORMAT PARQUET)")
        ->ThrowIfError();
      connection
        .Query("COPY (SELECT 2 id) TO '" + directory +
               "/b.parquet' (FORMAT PARQUET)")
        ->ThrowIfError();
      sql = "SELECT id FROM export_wrapped_parquet('" + directory +
            "/*.parquet', filename=true) WHERE filename LIKE '%/a.parquet'";
      file_filter = true;
    }
    auto native = connection.Query(sql);
    native->ThrowIfError();
    sdb::test::BeginStatement(*connection.context);
    auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
    auto get_op =
      FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_GET);
    ASSERT_TRUE(get_op);
    auto& get = downCast<LogicalGet>(*get_op);
    if (ordinal) {
      ASSERT_TRUE(FindLogicalPlanExportOperator(
        *plan, LogicalOperatorType::LOGICAL_WINDOW));
      ASSERT_TRUE(get.source_ordinality == OrdinalityType::WITH_ORDINALITY);
      ASSERT_FALSE(get.ordinality_idx.IsValid());
    }
    if (file_filter) {
      ASSERT_TRUE(get.extra_info.file_filter_expressions);
      ASSERT_FALSE(get.extra_info.file_filter_expressions->empty());
      ASSERT_FALSE(get.extra_info.file_filters.empty());
    }
    for (bool copy : {false, true}) {
      SCOPED_TRACE(copy);
      if (copy) {
        plan = plan->Copy();
        ASSERT_TRUE(plan);
        plan->ResolveOperatorTypes();
      }
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *plan);
      ASSERT_TRUE(exported.IsSuccess());
      auto generated_sql = exported.GetValue().query->ToString();
      if (ordinal) {
        ASSERT_TRUE(absl::StrContains(generated_sql, "WITH ORDINALITY"));
      }
      auto generated = connection.Query(generated_sql);
      generated->ThrowIfError();
      ASSERT_TRUE(generated->GetTypes() == native->GetTypes());
      ASSERT_TRUE(generated->RowCount() == native->RowCount());
      auto generated_rows = generated->Collection().GetRows();
      auto native_rows = native->Collection().GetRows();
      for (idx_t row = 0; row < native_rows.size(); row++) {
        for (idx_t column = 0; column < native->ColumnCount(); column++) {
          ASSERT_TRUE(
            Value::NotDistinctFrom(generated_rows.GetValue(column, row),
                                   native_rows.GetValue(column, row)));
        }
      }
    }
    connection.Rollback();
  }
}

TEST(SqlExportPlanSourcesTest, RetainsBoundSourceArgumentsAndReopensFiles) {
  Connection connection;
  connection.Query("SET VARIABLE sql_export_count=4")->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  const std::string variable_sql =
    "SELECT * FROM range(getvariable('sql_export_count')::BIGINT) ORDER BY ALL";
  auto plan = OptimizeLogicalPlanExportQuery(connection, variable_sql);
  auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
  ASSERT_TRUE(exported.IsSuccess());
  auto generated_sql = exported.GetValue().query->ToString();
  ASSERT_FALSE(absl::StrContains(generated_sql, "getvariable"));
  connection.Query("SET VARIABLE sql_export_count=2")->ThrowIfError();
  auto original = connection.Query(variable_sql);
  auto generated = connection.Query(generated_sql);
  original->ThrowIfError();
  generated->ThrowIfError();
  ASSERT_TRUE(original->RowCount() == 2);
  ASSERT_TRUE(generated->RowCount() == 4);

  auto csv_path = ExportPath("generic_source.csv");
  auto cleanup = absl::MakeCleanup([&] { std::filesystem::remove(csv_path); });
  connection
    .Query(
      "CREATE TEMP TABLE csv_source(i INTEGER, s VARCHAR);"
      "INSERT INTO csv_source VALUES (1, 'a'), (2, NULL);"
      "COPY csv_source TO " +
      Value(csv_path).ToSQLString() + " (HEADER, DELIMITER '|')")
    ->ThrowIfError();
  const auto count_sql = "SELECT count(*) FROM read_csv(" +
                         Value(csv_path).ToSQLString() +
                         ", header := true, delim := '|', auto_detect := true)";
  auto count_plan =
    OptimizeLogicalPlanExportQueryWithRepeatedPruning(connection, count_sql);
  auto& count_get = downCast<LogicalGet>(*FindLogicalPlanExportOperator(
    *count_plan, LogicalOperatorType::LOGICAL_GET));
  ASSERT_TRUE(count_get.GetColumnIds().size() == 1);
  ASSERT_TRUE(count_get.GetColumnIds()[0].IsEmptyColumn());
  auto count_export =
    LogicalPlanSQLExporter::Export(*connection.context, *count_plan);
  ASSERT_TRUE(count_export.IsSuccess());
  auto count_direct = connection.Query(count_sql);
  auto count_rebound =
    connection.Query(count_export.GetValue().query->ToString());
  count_direct->ThrowIfError();
  count_rebound->ThrowIfError();
  ASSERT_TRUE(SQLExportRows(*count_rebound, true) ==
              SQLExportRows(*count_direct, true));
  connection.Rollback();
}

TEST(SqlExportPlanSourcesTest, RetainsConsumedFilePredicates) {
  Connection connection;
  auto directory = ExportPath("file_predicates");
  auto cleanup =
    absl::MakeCleanup([&] { std::filesystem::remove_all(directory); });
  connection
    .Query(
      "COPY (SELECT * FROM (VALUES (10,1), (10,1), (NULL,1), (20,2), "
      "(30,NULL)) t(i,p)) TO " +
      Value(directory).ToSQLString() + " (FORMAT parquet, PARTITION_BY(p))")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  auto source = "read_parquet(" +
                Value(directory + "/*/*.parquet").ToSQLString() +
                ", hive_partitioning := true)";
  auto sql = "SELECT i FROM " + source + " WHERE p = 1 ORDER BY i";
  auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
  auto get =
    FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_GET);
  ASSERT_TRUE(get);
  auto& info = downCast<LogicalGet>(*get).extra_info;
  ASSERT_TRUE(info.file_filter_expressions);
  ASSERT_FALSE(info.file_filter_expressions->empty());
  auto copy = plan->Copy();
  auto copied_get =
    FindLogicalPlanExportOperator(*copy, LogicalOperatorType::LOGICAL_GET);
  ASSERT_TRUE(copied_get);
  auto& copied_info = downCast<LogicalGet>(*copied_get).extra_info;
  ASSERT_TRUE(copied_info.file_filter_expressions);
  ASSERT_TRUE(copied_info.file_filter_expressions->size() ==
              info.file_filter_expressions->size());
  for (idx_t index = 0; index < info.file_filter_expressions->size(); index++) {
    ASSERT_TRUE((*copied_info.file_filter_expressions)[index]->Equals(
      *(*info.file_filter_expressions)[index]));
  }
  ASSERT_TRUE(
    LogicalPlanSQLExporter::Export(*connection.context, *copy).IsSuccess());
  info.file_filter_expressions.reset();
  auto missing = LogicalPlanSQLExporter::Export(*connection.context, *plan);
  ASSERT_TRUE(missing.HasError());
  ASSERT_TRUE(missing.GetIssues()[0].construct ==
              LogicalPlanVerificationConstructIdentity::ExportFeature(
                "file_filter_residual"));
  connection.Rollback();
}

TEST(SqlExportPlanSourcesTest, RendersTheRetainedTableATClause) {
  Connection connection;
  connection.Query("CREATE TEMP TABLE versioned(i INTEGER)")->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  auto plan =
    OptimizeLogicalPlanExportQuery(connection, "SELECT i FROM versioned");
  auto get =
    FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_GET);
  ASSERT_TRUE(get);
  downCast<LogicalGet>(*get).at_clause =
    std::make_unique<BoundAtClause>(Identifier("VERSION"), Value::BIGINT(3));
  auto copy = plan->Copy();
  auto copied_get =
    FindLogicalPlanExportOperator(*copy, LogicalOperatorType::LOGICAL_GET);
  ASSERT_TRUE(copied_get);
  ASSERT_TRUE(downCast<LogicalGet>(*copied_get).at_clause);
  ASSERT_TRUE(downCast<LogicalGet>(*copied_get).at_clause->GetValue() ==
              Value::BIGINT(3));
  for (auto exported_plan : {plan.get(), copy.get()}) {
    auto exported =
      LogicalPlanSQLExporter::Export(*connection.context, *exported_plan);
    ASSERT_TRUE(exported.IsSuccess());
    auto text = exported.GetValue().query->ToString();
    ASSERT_TRUE(absl::StrContains(
      text,
      absl::StrCat("AT (VERSION => ",
                   ConstantExpression::FromValue(Value::BIGINT(3))->ToString(),
                   ")")))
      << text;
  }
  connection.Rollback();
}

TEST(SqlExportPlanSourcesTest, TableRowNumberSQLExportRetainsStreamEffects) {
  for (auto consumption : {0, 1, 2}) {
    for (bool late_error : {false, true}) {
      std::vector<std::string> expected_rows;
      Value expected_sequence;
      bool expected_error = false;
      for (auto route : {0, 3, 4, 5}) {
        if (route >= 4 && (consumption != 0 || late_error)) {
          continue;
        }
        SCOPED_TRACE(consumption);
        SCOPED_TRACE(late_error);
        SCOPED_TRACE(route);

        Connection connection;
        connection
          .Query(
            "SET GLOBAL threads=1; "
            "SET max_streaming_buffer_size='1b'; SET SESSION "
            "preserve_insertion_order=true; CREATE OR REPLACE SEQUENCE "
            "seq; "
            "CREATE TEMP TABLE stream_numbers AS SELECT i FROM "
            "range(10000)t(i); "
            "DELETE FROM stream_numbers WHERE i%5=1")
          ->ThrowIfError();
        sdb::test::BeginStatement(*connection.context);
        auto sql =
          std::string("SELECT i,n,nextval('seq'),") +
          (late_error
             ? "CASE WHEN n>4096 THEN error('row number stream') ELSE 'ok' END"
             : "'ok'") +
          " FROM (SELECT i,row_number() OVER () n FROM stream_numbers)" +
          (consumption == 1 ? " LIMIT 1" : "");
        auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
        if (route == 4) {
          plan = plan->Copy();
          ASSERT_TRUE(plan);
          plan->ResolveOperatorTypes();
        }
        auto exported =
          LogicalPlanSQLExporter::Export(*connection.context, *plan);
        ASSERT_TRUE(exported.IsSuccess());
        QueryParameters parameters;
        parameters.result_eagerness = ResultEagerness::AUTO;
        std::unique_ptr<QueryResult> result;
        plan.reset();
        if (route == 0) {
          result = connection.Submit(sql, parameters);
        } else if (route == 3 || route == 4) {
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
            std::string value;
            for (idx_t col = 0; col < chunk->ColumnCount(); col++) {
              value += chunk->GetValue(col, row).ToSQLString() + "|";
            }
            rows.push_back(std::move(value));
          }
          if (consumption == 2) {
            break;
          }
        }
        auto has_error = (stream ? stream->HasError() : result->HasError());
        if (has_error) {
          ASSERT_TRUE(absl::StrContains(
            (stream ? stream->GetError() : result->GetError()),
            "row number stream"));
        }
        stream.reset();
        result.reset();
        connection.Rollback();
        auto sequence = connection.Query("SELECT currval('seq')");
        sequence->ThrowIfError();
        auto last_value = sequence->Collection().GetValue(0, 0);
        if (consumption == 2) {
          auto total = connection.Query("SELECT count(*) FROM stream_numbers");
          total->ThrowIfError();
          if (!has_error) {
            ASSERT_FALSE(rows.empty());
          }
          auto drawn = last_value.GetValue<int64_t>();
          ASSERT_TRUE(drawn >= NumericCast<int64_t>(rows.size()));
          ASSERT_TRUE(drawn <
                      total->Collection().GetValue(0, 0).GetValue<int64_t>());
        }
        if (route == 0) {
          expected_rows = std::move(rows);
          expected_sequence = last_value;
          expected_error = has_error;
        } else {
          if (consumption == 2 || has_error) {
            auto prefix = expected_rows;
            prefix.resize(std::min<idx_t>(rows.size(), prefix.size()));
            rows.resize(prefix.size());
            ASSERT_TRUE(rows == prefix);
          } else {
            ASSERT_TRUE(rows == expected_rows);
          }
          if (consumption != 2) {
            ASSERT_TRUE(has_error == expected_error);
            ASSERT_TRUE(Value::NotDistinctFrom(last_value, expected_sequence));
          }
        }
      }
    }
  }
}

TEST(SqlExportPlanSourcesTest, PreservesFilteredRowNumbering) {
  Connection connection;
  connection
    .Query("CREATE TEMP TABLE filtered_numbers AS SELECT i FROM range(100)t(i)")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  for (bool copy : {false, true}) {
    auto plan = OptimizeLogicalPlanExportQuery(
      connection, "SELECT i,row_number() OVER () FROM filtered_numbers");
    auto& get = downCast<LogicalGet>(
      *FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_GET));
    auto filtered = OptimizeLogicalPlanExportQuery(
      connection, "SELECT i FROM filtered_numbers WHERE i>50");
    auto& filtered_get = downCast<LogicalGet>(*FindLogicalPlanExportOperator(
      *filtered, LogicalOperatorType::LOGICAL_GET));
    ASSERT_TRUE(filtered_get.table_filters.HasFilters());
    get.table_filters = std::move(filtered_get.table_filters);
    if (copy) {
      plan = plan->Copy();
      ASSERT_TRUE(plan);
      plan->ResolveOperatorTypes();
    }
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(exported.IsSuccess());
    auto generated = connection.Query(exported.GetValue().query->ToString());
    generated->ThrowIfError();
    connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
    auto native =
      connection.Query(std::make_unique<LogicalPlanStatement>(std::move(plan)));
    native->ThrowIfError();
    ASSERT_EQ(SQLExportRows(*generated, true), SQLExportRows(*native, true));
    ASSERT_TRUE(native->RowCount() == 49);
    ASSERT_TRUE(native->Collection().GetValue(0, 0) == Value::BIGINT(51));
    ASSERT_TRUE(native->Collection().GetValue(1, 0) == Value::BIGINT(1));
    connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
  }
  auto plan = OptimizeLogicalPlanExportQuery(
    connection, "SELECT i,row_number() OVER () FROM filtered_numbers");
  auto& get = downCast<LogicalGet>(
    *FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_GET));
  get.dynamic_filters = std::make_shared<DynamicTableFilterSet>();
  auto dynamic = LogicalPlanSQLExporter::Export(*connection.context, *plan);
  ASSERT_TRUE(dynamic.IsSuccess());
  auto result = connection.Query(dynamic.GetValue().query->ToString());
  result->ThrowIfError();
  ASSERT_EQ(result->RowCount(), 100);
  connection.Rollback();
}

TEST(SqlExportPlanSourcesTest,
     TableSQLExportDistinguishesPruningHintsFromRowFilters) {
  Connection connection;
  connection
    .Query(
      "CREATE TEMP TABLE hinted_scan AS SELECT i,i%7 v FROM range(100)t(i)")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  for (bool numbered : {false, true}) {
    for (bool use_copy : {false, true}) {
      auto sql = std::string("SELECT i,v") +
                 (numbered ? ",row_number() OVER ()" : "") +
                 " FROM hinted_scan";
      auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
      auto& get = downCast<LogicalGet>(*FindLogicalPlanExportOperator(
        *plan, LogicalOperatorType::LOGICAL_GET));
      auto donor = OptimizeLogicalPlanExportQuery(
        connection, "SELECT i,v FROM hinted_scan WHERE i>v");
      auto& donor_get = downCast<LogicalGet>(*FindLogicalPlanExportOperator(
        *donor, LogicalOperatorType::LOGICAL_GET));
      ASSERT_TRUE(donor_get.table_filters.HasMultiColumnFilters());
      ASSERT_FALSE(donor_get.table_filters.HasFilters());
      get.table_filters = std::move(donor_get.table_filters);
      if (use_copy) {
        plan = plan->Copy();
        ASSERT_TRUE(plan);
        plan->ResolveOperatorTypes();
      }
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *plan);
      ASSERT_TRUE(exported.IsSuccess());
      connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
      auto native = connection.Query(
        std::make_unique<LogicalPlanStatement>(std::move(plan)));
      native->ThrowIfError();
      ASSERT_TRUE(native->RowCount() == 100);
      ASSERT_TRUE(native->Collection().GetValue(0, 0) == Value::BIGINT(0));
      if (numbered) {
        ASSERT_TRUE(native->Collection().GetValue(2, 0) == Value::BIGINT(1));
      }
      connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
      {
        auto generated =
          connection.Query(exported.GetValue().query->ToString());
        generated->ThrowIfError();
        ASSERT_TRUE(generated->GetTypes() == native->GetTypes());
        ASSERT_TRUE(SQLExportRows(*generated, false) ==
                    SQLExportRows(*native, false));
      }
    }
  }
  auto file_filtered =
    OptimizeLogicalPlanExportQuery(connection, "SELECT i,v FROM hinted_scan");
  auto& file_filtered_get = downCast<LogicalGet>(*FindLogicalPlanExportOperator(
    *file_filtered, LogicalOperatorType::LOGICAL_GET));
  file_filtered_get.extra_info.file_filters = "i > 50";
  auto file_filtered_export =
    LogicalPlanSQLExporter::Export(*connection.context, *file_filtered);
  ASSERT_TRUE(file_filtered_export.HasError());
  ASSERT_TRUE(file_filtered_export.GetIssues()[0].construct ==
              LogicalPlanVerificationConstructIdentity::ExportFeature(
                "file_filter_residual"));
  connection.Query("CREATE SEQUENCE hint_calls")->ThrowIfError();
  for (const auto& sql :
       {"SELECT i,v FROM hinted_scan WHERE i>v AND nextval('hint_calls')>0",
        "SELECT i,v FROM hinted_scan WHERE i<v"}) {
    auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
    auto& get = downCast<LogicalGet>(
      *FindLogicalPlanExportOperator(*plan, LogicalOperatorType::LOGICAL_GET));
    auto donor = OptimizeLogicalPlanExportQuery(
      connection, "SELECT i,v FROM hinted_scan WHERE i>v");
    auto& donor_get = downCast<LogicalGet>(
      *FindLogicalPlanExportOperator(*donor, LogicalOperatorType::LOGICAL_GET));
    get.table_filters = std::move(donor_get.table_filters);
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(exported.IsSuccess());
    auto generated = connection.Query(exported.GetValue().query->ToString());
    auto fresh = connection.Query(sql);
    generated->ThrowIfError();
    fresh->ThrowIfError();
    ASSERT_TRUE(generated->GetTypes() == fresh->GetTypes());
    ASSERT_TRUE(SQLExportRows(*generated, false) ==
                SQLExportRows(*fresh, false));
  }
  connection.Rollback();
}

TEST(SqlExportPlanSourcesTest, PreservesSecureViewCastsThroughRepeatedPruning) {
  Connection connection;
  connection.Query("CREATE SCHEMA secret")->ThrowIfError();
  connection
    .Query(
      "CREATE TABLE secret.path_data(s STRUCT(a INTEGER, b STRUCT(c "
      "VARCHAR, d "
      "VARCHAR)), t INTEGER)")
    ->ThrowIfError();
  connection
    .Query(
      "INSERT INTO secret.path_data VALUES "
      "({'a':1,'b':{'c':'bad','d':'2'}},10), "
      "({'a':NULL,'b':{'c':'3','d':NULL}},20), (NULL,30)")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE SECURE VIEW secret.secure_paths(first, second) AS SELECT s, t "
      "FROM secret.path_data")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE SECURE VIEW secret.secure_paths_twice AS SELECT * FROM "
      "secret.secure_paths")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);

  const std::string sql =
    "SELECT (first.b::STRUCT(c BIGINT,d BIGINT)).d FROM "
    "secret.secure_paths_twice ORDER BY second";
  auto plan =
    OptimizeLogicalPlanExportQueryWithRepeatedPruning(connection, sql);
  ASSERT_TRUE(FindLogicalPlanExportOperator(
    *plan, LogicalOperatorType::LOGICAL_SECURE_VIEW));
  auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
  ASSERT_TRUE(exported.IsSuccess());
  auto text = exported.GetValue().query->ToString();
  plan.reset();
  connection.Rollback();
  auto direct = connection.Query(sql);
  auto generated = connection.Query(text);
  SCOPED_TRACE(direct->GetError());
  SCOPED_TRACE(generated->GetError());
  ASSERT_TRUE(direct->HasError());
  ASSERT_TRUE(generated->HasError());
  ASSERT_TRUE(absl::StrContains(direct->GetError(), "bad"));
  ASSERT_TRUE(absl::StrContains(generated->GetError(), "bad"));
  auto statement = std::make_unique<SelectStatement>();
  statement->node = exported.GetValue().query->Copy();
  auto ast = connection.Query(std::move(statement));
  ASSERT_TRUE(ast->HasError());
  ASSERT_TRUE(absl::StrContains(ast->GetError(), "bad"));
}

TEST(SqlExportPlanSourcesTest, RejectsIncompleteSecureViewMetadata) {
  Connection connection;

  {
    SCOPED_TRACE("legacy display-only node");
    auto view = std::make_unique<LogicalSecureView>(
      "legacy", IntegerValues(TableIndex(8400), {{1}}));
    view->ResolveOperatorTypes();
    auto result = LogicalPlanSQLExporter::Export(*connection.context, *view);
    RequirePlanExportIssue(
      result, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
  }
  {
    SCOPED_TRACE("incomplete caller predicates");
    connection.Query("CREATE TEMP TABLE source_data(a INTEGER, b INTEGER)")
      ->ThrowIfError();
    connection.Query("INSERT INTO source_data VALUES (1,2),(2,3),(NULL,4)")
      ->ThrowIfError();
    connection
      .Query("CREATE SECURE VIEW secure_data AS SELECT a,b FROM source_data")
      ->ThrowIfError();
    sdb::test::BeginStatement(*connection.context);
    auto plan = OptimizeLogicalPlanExportQuery(
      connection, "SELECT b FROM secure_data WHERE a=1");
    auto& view = downCast<LogicalSecureView>(*FindLogicalPlanExportOperator(
      *plan, LogicalOperatorType::LOGICAL_SECURE_VIEW));
    ASSERT_TRUE(view.source_filters.size() == 1);
    ASSERT_TRUE(view.pushed_filters.size() == 1);
    ASSERT_TRUE(
      LogicalPlanSQLExporter::Export(*connection.context, *plan).IsSuccess());
    view.source_filters[0].reset();
    auto missing_mapping =
      LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(missing_mapping.HasError());
    ASSERT_TRUE(*missing_mapping.GetIssues()[0].construct->identifier ==
                "secure_view_filter");
    view.source_filters.clear();
    auto missing_predicate =
      LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(missing_predicate.HasError());
    ASSERT_TRUE(*missing_predicate.GetIssues()[0].construct->identifier ==
                "secure_view_filter");
    connection.Rollback();
  }

  {
    SCOPED_TRACE("incomplete current mapping");
    sdb::test::BeginStatement(*connection.context);
    auto plan =
      OptimizeLogicalPlanExportQuery(connection, "SELECT b FROM secure_data");
    auto& view = downCast<LogicalSecureView>(*FindLogicalPlanExportOperator(
      *plan, LogicalOperatorType::LOGICAL_SECURE_VIEW));
    ASSERT_FALSE(view.output_expressions.empty());
    view.output_expressions.pop_back();
    auto result = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    RequirePlanExportIssue(
      result, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE,
      {LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
       {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0}}});
    connection.Rollback();
  }
}

}  // namespace duckdb::plan_test
