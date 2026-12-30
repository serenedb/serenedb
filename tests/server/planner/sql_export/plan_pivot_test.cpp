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
#include <absl/strings/str_cat.h>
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
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/parser/statement/select.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/operator/pivot.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/plan.hpp"
#include "tests/server/planner/sql_export/query.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb::plan_test {

using irs::utils::downCast;

static void RequirePivotStreamingEffects(Connection& connection) {
  for (idx_t route = 0; route < 4; route++) {
    SCOPED_TRACE(route);
    auto sequence = "pivot_stream_" + absl::StrCat(route);
    connection.Query("CREATE SEQUENCE " + sequence)->ThrowIfError();
    auto sql =
      "SELECT g,a_s FROM (SELECT i g, CASE WHEN i%2=0 THEN 'a' ELSE 'b' END k, "
      "i v, "
      "nextval('" +
      sequence +
      "') e FROM range(5000)t(i)) t PIVOT (sum(v) AS s, max(e) AS effect FOR k "
      "IN ('a','b','z'))";
    QueryParameters parameters;
    parameters.result_eagerness = ResultEagerness::AUTO;
    std::unique_ptr<QueryResult> result;
    if (route == 0) {
      result = connection.Submit(sql, parameters);
    } else {
      auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
      if (route == 3) {
        plan = plan->Copy();
      }
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *plan);
      if (exported.HasError()) {
        SCOPED_TRACE(exported.GetIssues()[0].message);
        ASSERT_TRUE(exported.IsSuccess());
      }
      if (route == 2) {
        auto statement = std::make_unique<SelectStatement>();
        statement->node = std::move(exported.GetValue().query);
        result = connection.Submit(std::move(statement), parameters);
      } else {
        result =
          connection.Submit(exported.GetValue().query->ToString(), parameters);
      }
    }
    ASSERT_FALSE(result->HasError());
    ASSERT_TRUE(result->HasBufferedData());
    QueryResultStream<> stream(std::move(result));
    auto first = stream.Fetch();
    ASSERT_TRUE(first);
    ASSERT_TRUE(first->size() > 0);
    stream.Close();
    ASSERT_FALSE(stream.HasError());
    auto effect = connection.Query("SELECT currval('" + sequence + "')");
    effect->ThrowIfError();
    ASSERT_TRUE(effect->Collection().GetValue(0, 0) == Value::BIGINT(5000));
  }
}

static BoundAggregateExpression& PivotAggregate(LogicalOperator& plan,
                                                idx_t aggregate_idx = 0) {
  auto pivot =
    FindLogicalPlanExportOperator(plan, LogicalOperatorType::LOGICAL_PIVOT);
  if (!pivot) {
    throw InternalException("Missing pivot");
  }
  auto& aggregates = downCast<LogicalPivot>(*pivot).bound_pivot.aggregates;
  EXPECT_LT(aggregate_idx, aggregates.size());
  EXPECT_TRUE(aggregates.at(aggregate_idx)->GetExpressionClass() ==
              ExpressionClass::BOUND_AGGREGATE);
  return downCast<BoundAggregateExpression>(*aggregates[aggregate_idx]);
}

static void RequirePivotSQLExportFailure(Connection& connection,
                                         std::unique_ptr<LogicalOperator> plan,
                                         const std::string& message) {
  auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
  ASSERT_TRUE(exported.HasError());
  ASSERT_TRUE(exported.GetIssues().size() == 1);
  SCOPED_TRACE(exported.GetIssues()[0].message);
  ASSERT_TRUE(exported.GetIssues()[0].code ==
              LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
  ASSERT_TRUE(absl::StrContains(exported.GetIssues()[0].message, message));
}

struct PivotNonstandardEmptySum {
  static bool IgnoreNull() { return true; }

  static void Initialize(int64_t& state) { state = 0; }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    state += input.GetSize();
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput&, idx_t count) {
    state += input.GetSize() * count;
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target += source;
  }

  template<typename RESULT_TYPE, typename STATE>
  static void Finalize(STATE& state, RESULT_TYPE& result,
                       AggregateFinalizeData&) {
    result = state + 99;
  }
};

struct PivotNonstandardEmptyIntegerSum {
  static bool IgnoreNull() { return true; }

  static void Initialize(int64_t& state) { state = 0; }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    state += input;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput&, idx_t count) {
    state += input * count;
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target += source;
  }

  template<typename RESULT_TYPE, typename STATE>
  static void Finalize(STATE& state, RESULT_TYPE& result,
                       AggregateFinalizeData&) {
    result = hugeint_t(state + 99);
  }
};

void RegisterPivotAggregates(BuiltinFunctions& loader) {
  auto integer_sum =
    AggregateFunction::UnaryAggregate<int64_t, int32_t, hugeint_t,
                                      PivotNonstandardEmptyIntegerSum>(
      LogicalType::INTEGER, LogicalType::HUGEINT);
  integer_sum.SetName("pivot_custom_sum");
  AggregateFunctionSet functions("pivot_custom_sum");
  functions.AddFunction(std::move(integer_sum));
  for (auto name :
       {Identifier("pivot_custom_sum"), Identifier("fallible_default"),
        Identifier("volatile_default")}) {
    auto function =
      AggregateFunction::UnaryAggregate<int64_t, string_t, int64_t,
                                        PivotNonstandardEmptySum>(
        LogicalType::VARCHAR, LogicalType::BIGINT);
    function.SetName(name);
    if (name == "pivot_custom_sum") {
      functions.AddFunction(std::move(function));
      continue;
    }
    if (name == "fallible_default") {
      function.SetFallible();
    } else {
      function.SetVolatile();
    }
    loader.AddFunction(std::move(function));
  }
  loader.AddFunction(std::move(functions));
}
SDB_TEST_FUNCTIONS kPivotAggregates{"pivot custom empty values",
                                    &RegisterPivotAggregates};

TEST(SqlExportPlanPivotTest, ReconstructsListPIVOTBarriers) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  connection
    .Query(
      "SET pivot_filter_threshold=0; SET threads=1; SET "
      "max_streaming_buffer_size='1b'")
    ->ThrowIfError();

  auto optimized_sum =
    OptimizeLogicalPlanExportQuery(connection,
                                   "FROM (VALUES ('a',1),('b',2)) t(k,v) PIVOT "
                                   "(sum(v) FOR k IN ('a','b','z'))");
  auto& sum = PivotAggregate(*optimized_sum);
  ASSERT_TRUE(sum.Function().GetDefinition());
  ASSERT_TRUE(sum.Function().GetDefinition()->GetName() == "sum");
  ASSERT_TRUE(sum.Function().GetName() == "sum");
  auto sum_no_overflow =
    GetBuiltinAggregateFunction(*connection.context, "sum_no_overflow",
                                sum.Function().GetLogicalArguments());
  sum.FunctionMutable().ReplaceImplementation(*sum_no_overflow);
  ASSERT_TRUE(sum.Function().GetName() == "sum_no_overflow");
  ASSERT_TRUE(
    LogicalPlanSQLExporter::Export(*connection.context, *optimized_sum)
      .IsSuccess());
  RequirePivotStreamingEffects(connection);
  connection.Rollback();
}

TEST(SqlExportPlanPivotTest, ValidatesNoncanonicalPIVOTDefaultsAndListSources) {
  auto require_default = [](Connection& connection,
                            std::unique_ptr<LogicalOperator> plan,
                            const std::string& sql) {
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    SCOPED_TRACE(
      (exported.HasError() ? exported.GetIssues()[0].message : std::string()));
    ASSERT_TRUE(exported.IsSuccess());
    auto original = connection.Query(sql);
    original->ThrowIfError();
    auto generated = connection.Query(exported.GetValue().query->ToString());
    generated->ThrowIfError();
    ASSERT_TRUE(generated->GetTypes() == original->GetTypes());
    ASSERT_TRUE(SQLExportRows(*generated, false) ==
                SQLExportRows(*original, false));
    auto statement = std::make_unique<SelectStatement>();
    statement->node = std::move(exported.GetValue().query);
    auto ast = connection.Query(std::move(statement));
    ast->ThrowIfError();
    ASSERT_TRUE(ast->GetTypes() == original->GetTypes());
    ASSERT_TRUE(SQLExportRows(*ast, false) == SQLExportRows(*original, false));
  };

  {
    SCOPED_TRACE("replaced aggregate empty result");

    Connection connection;
    connection.Query("SET pivot_filter_threshold=0")->ThrowIfError();
    sdb::test::BeginStatement(*connection.context);
    const std::string sql =
      "FROM (VALUES ('a','x')) t(k,v) PIVOT(pivot_custom_sum(v) FOR k IN "
      "('a','z'))";
    for (bool use_copy : {false, true}) {
      SCOPED_TRACE(use_copy);
      auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
      if (use_copy) {
        plan = plan->Copy();
        ASSERT_TRUE(plan);
        plan->ResolveOperatorTypes();
      }
      require_default(connection, std::move(plan), sql);
    }
    connection.Rollback();
  }

  {
    SCOPED_TRACE("modified registered aggregate empty result");

    Connection connection;
    connection.Query("SET pivot_filter_threshold=0")->ThrowIfError();
    sdb::test::BeginStatement(*connection.context);
    struct PivotDefaultCase {
      std::string sql;
      std::vector<Value> expected;
    };
    for (const auto& test :
         {PivotDefaultCase{
            "FROM (VALUES ('a',1)) t(k,v) PIVOT(pivot_custom_sum(v) FOR k IN "
            "('a','z'))",
            {Value::HUGEINT(hugeint_t(100)), Value::HUGEINT(hugeint_t(99))}},
          PivotDefaultCase{
            "FROM (VALUES ('a_b','c',1)) t(k1,k2,v) "
            "PIVOT(pivot_custom_sum(v) FOR (k1,k2) IN "
            "(('a_b','c'),('a','b_c'),('z','z')))",
            {Value::HUGEINT(hugeint_t(100)), Value::HUGEINT(hugeint_t(99)),
             Value::HUGEINT(hugeint_t(99))}},
          PivotDefaultCase{
            "FROM (SELECT 'a' k, 1 v WHERE false) t PIVOT(pivot_custom_sum(v) "
            "FOR k IN "
            "('a','z'))",
            {Value::HUGEINT(hugeint_t(99)), Value::HUGEINT(hugeint_t(99))}},
          PivotDefaultCase{
            "FROM (VALUES ('g','a',1)) t(g,k,v) PIVOT(pivot_custom_sum(v) "
            "FOR k IN ('a','z'))",
            {Value("g"), Value::HUGEINT(hugeint_t(100)),
             Value::HUGEINT(hugeint_t(99))}}}) {
      SCOPED_TRACE(test.sql);
      auto direct = connection.Query(test.sql);
      direct->ThrowIfError();
      ASSERT_TRUE(direct->RowCount() == 1);
      ASSERT_TRUE(direct->ColumnCount() == test.expected.size());
      auto direct_rows = direct->Collection().GetRows();
      for (idx_t column_idx = 0; column_idx < test.expected.size();
           column_idx++) {
        ASSERT_TRUE(Value::NotDistinctFrom(direct_rows.GetValue(column_idx, 0),
                                           test.expected[column_idx]));
      }
      for (bool use_copy : {false, true}) {
        SCOPED_TRACE(use_copy);
        auto plan = OptimizeLogicalPlanExportQuery(connection, test.sql);
        if (use_copy) {
          plan = plan->Copy();
          ASSERT_TRUE(plan);
          plan->ResolveOperatorTypes();
        }
        require_default(connection, std::move(plan), test.sql);
      }
    }
    connection.Rollback();
  }

  {
    SCOPED_TRACE(
      "volatile and fallible empty defaults cannot move into execution");
    for (bool fallible : {false, true}) {
      SCOPED_TRACE(fallible);

      Connection connection;
      connection.Query("SET pivot_filter_threshold=0")->ThrowIfError();
      sdb::test::BeginStatement(*connection.context);
      const std::string sql =
        std::string("FROM (VALUES ('a','x')) t(k,v) PIVOT(") +
        (fallible ? "fallible_default" : "volatile_default") +
        "(v) FOR k IN "
        "('a','z'))";
      for (bool use_copy : {false, true}) {
        auto plan = OptimizeLogicalPlanExportQuery(connection, sql);
        if (use_copy) {
          plan = plan->Copy();
          ASSERT_TRUE(plan);
          plan->ResolveOperatorTypes();
        }
        RequirePivotSQLExportFailure(connection, std::move(plan),
                                     "before query execution");
      }
      connection.Rollback();
    }
  }

  {
    SCOPED_TRACE("supplied aligned lists");

    Connection connection;
    connection
      .Query("SET SESSION disabled_optimizers='compressed_materialization'")
      ->ThrowIfError();
    connection.Query("SET pivot_filter_threshold=0")->ThrowIfError();
    sdb::test::BeginStatement(*connection.context);
    const std::string pivot_sql =
      "FROM (VALUES ('g','a',1)) t(g,k,v) PIVOT(sum(v) FOR k IN ('a','b'))";
    for (const auto& child_sql : {
           "SELECT 'g' g,[10::HUGEINT] v,[0] k UNION ALL SELECT "
           "'g',[20::HUGEINT],[1]",
           "SELECT 'g' g,[]::HUGEINT[] v,[]::INTEGER[] k",
           "SELECT 'g' g,[10::HUGEINT,NULL] v,[0,1] k",
           "SELECT 'g1' g,[10::HUGEINT] v,[0] k UNION ALL SELECT "
           "'g2',[20::HUGEINT],[1]",
           "SELECT 'g' g,[10::HUGEINT,20::HUGEINT] v,[1,0] k",
           "SELECT i::VARCHAR g,[i::HUGEINT,NULL,i::HUGEINT+10] "
           "v,[0,NULL,1] k FROM range(3) t(i)",
         }) {
      for (bool use_copy : {false, true}) {
        SCOPED_TRACE(child_sql);
        SCOPED_TRACE(use_copy);
        auto original = OptimizeLogicalPlanExportQuery(connection, pivot_sql);
        auto pivot = FindLogicalPlanExportOperator(
          *original, LogicalOperatorType::LOGICAL_PIVOT);
        ASSERT_TRUE(pivot);
        auto plan = pivot->Copy();
        downCast<LogicalPivot>(*plan).pivot_index = TableIndex(100000);
        plan->children[0] =
          OptimizeLogicalPlanExportQuery(connection, child_sql);
        plan->ResolveOperatorTypes();
        if (use_copy) {
          plan = plan->Copy();
          ASSERT_TRUE(plan);
          plan->ResolveOperatorTypes();
        }
        ASSERT_EQ(plan->children[0]->types, pivot->children[0]->types)
          << child_sql;
        auto native_plan = plan->Copy();
        native_plan->ResolveOperatorTypes();
        auto exported =
          LogicalPlanSQLExporter::Export(*connection.context, *plan);
        SCOPED_TRACE((exported.HasError() ? exported.GetIssues()[0].message
                                          : std::string()));
        ASSERT_TRUE(exported.IsSuccess());
        auto text = exported.GetValue().query->ToString();
        auto native = connection.Query(
          std::make_unique<LogicalPlanStatement>(std::move(native_plan)));
        native->ThrowIfError();
        auto generated = connection.Query(text);
        generated->ThrowIfError();
        ASSERT_TRUE(generated->GetTypes() == native->GetTypes());
        ASSERT_TRUE(SQLExportRows(*generated, false) ==
                    SQLExportRows(*native, false));
        auto statement = std::make_unique<SelectStatement>();
        statement->node = std::move(exported.GetValue().query);
        auto ast = connection.Query(std::move(statement));
        ast->ThrowIfError();
        ASSERT_TRUE(ast->GetTypes() == native->GetTypes());
        ASSERT_TRUE(SQLExportRows(*ast, false) ==
                    SQLExportRows(*native, false));
      }
    }
    connection.Rollback();
  }
}

}  // namespace duckdb::plan_test
