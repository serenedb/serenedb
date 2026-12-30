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
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/parser/statement/select.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/pivot.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/plan.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb::plan_test {

using irs::utils::downCast;

struct PivotRow {
  std::vector<Value> groups;
  std::vector<Value> values;
  std::vector<Value> positions;
};

static std::unique_ptr<LogicalPivot> ListPivot(Connection& connection,
                                               std::string_view name,
                                               const LogicalType& argument,
                                               std::vector<PivotRow> input,
                                               idx_t columns = 2) {
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::make_unique<BoundColumnRefExpression>(
    argument, ColumnBinding(TableIndex(1), ProjectionIndex(0))));
  auto aggregate =
    BindBuiltinAggregate(*connection.context, name, std::move(arguments));
  const auto& type = aggregate->GetReturnType();
  const auto groups = input.front().groups.size();
  BoundPivotInfo info{
    groups, std::vector<LogicalType>(groups, LogicalType::VARCHAR), {}};
  info.types.insert(info.types.end(), columns, type);
  std::vector<std::vector<Value>> rows;
  for (auto& row : input) {
    row.groups.push_back(Value::LIST(type, std::move(row.values)));
    row.groups.push_back(
      Value::LIST(LogicalType::INTEGER, std::move(row.positions)));
    rows.push_back(std::move(row.groups));
  }
  info.aggregates.push_back(std::move(aggregate));
  return std::make_unique<LogicalPivot>(
    TableIndex(4), PlanValues(TableIndex(2), std::move(rows)), std::move(info));
}

static void CheckPivotExport(Connection& connection, LogicalPivot& pivot,
                             const std::vector<Value>& expected = {}) {
  auto native_plan = pivot.Copy();
  native_plan->ResolveOperatorTypes();
  auto native = connection.Query(
    std::make_unique<LogicalPlanStatement>(std::move(native_plan)));
  native->ThrowIfError();
  if (!expected.empty()) {
    ASSERT_EQ(native->RowCount(), 1);
    ASSERT_EQ(native->ColumnCount(), expected.size());
    for (idx_t i = 0; i < expected.size(); ++i) {
      EXPECT_TRUE(Value::NotDistinctFrom(native->Collection().GetValue(i, 0),
                                         expected[i]));
    }
  }
  for (bool copy : {false, true}) {
    SCOPED_TRACE(copy);
    auto copied = copy ? pivot.Copy() : nullptr;
    auto& plan = copy ? *copied : pivot;
    plan.ResolveOperatorTypes();
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, plan);
    ASSERT_TRUE(exported.IsSuccess()) << exported.GetIssues().front().message;
    auto generated = connection.Query(exported.GetValue().query->ToString());
    generated->ThrowIfError();
    auto statement = std::make_unique<SelectStatement>();
    statement->node = std::move(exported.GetValue().query);
    auto ast = connection.Query(std::move(statement));
    ast->ThrowIfError();
    for (auto* result : {generated.get(), ast.get()}) {
      EXPECT_EQ(result->GetTypes(), native->GetTypes());
      EXPECT_EQ(SQLExportRows(*result, false), SQLExportRows(*native, false));
    }
  }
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

static Value Huge(int64_t value) { return Value::HUGEINT(hugeint_t(value)); }

TEST(SqlExportPlanPivotTest, ExportsReplacedSumAndAlignedLists) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto plan = ListPivot(
    connection, "sum", LogicalType::INTEGER,
    {{{Value("g")}, {Huge(10)}, {Value::INTEGER(0)}},
     {{Value("g")}, {Huge(20)}, {Value::INTEGER(1)}},
     {{Value("empty")}, {}, {}},
     {{Value("null")},
      {Huge(10), Value(LogicalType::HUGEINT)},
      {Value::INTEGER(0), Value::INTEGER(1)}},
     {{Value("reversed")},
      {Huge(10), Huge(20)},
      {Value::INTEGER(1), Value::INTEGER(0)}},
     {{Value("excluded")},
      {Huge(1), Value(LogicalType::HUGEINT), Huge(11)},
      {Value::INTEGER(0), Value(LogicalType::INTEGER), Value::INTEGER(1)}}});
  auto& sum =
    downCast<BoundAggregateExpression>(*plan->bound_pivot.aggregates[0]);
  ASSERT_TRUE(sum.Function().GetDefinition());
  ASSERT_EQ(sum.Function().GetDefinition()->GetName(), "sum");
  ASSERT_EQ(sum.Function().GetName(), "sum");
  CheckPivotExport(connection, *plan);
  auto implementation =
    GetBuiltinAggregateFunction(*connection.context, "sum_no_overflow",
                                sum.Function().GetLogicalArguments());
  sum.FunctionMutable().ReplaceImplementation(*implementation);
  ASSERT_EQ(sum.Function().GetName(), "sum_no_overflow");
  CheckPivotExport(connection, *plan);
  connection.Rollback();
}

TEST(SqlExportPlanPivotTest, PreservesOverloadedEmptyDefaults) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto text = ListPivot(connection, "pivot_custom_sum", LogicalType::VARCHAR,
                        {{{}, {Value::BIGINT(100)}, {Value::INTEGER(0)}}});
  CheckPivotExport(connection, *text, {Value::BIGINT(100), Value::BIGINT(99)});
  auto integer = ListPivot(connection, "pivot_custom_sum", LogicalType::INTEGER,
                           {{{}, {Huge(100)}, {Value::INTEGER(0)}}}, 3);
  CheckPivotExport(connection, *integer, {Huge(100), Huge(99), Huge(99)});
  auto empty = ListPivot(connection, "pivot_custom_sum", LogicalType::INTEGER,
                         {{{}, {}, {}}});
  CheckPivotExport(connection, *empty, {Huge(99), Huge(99)});
  auto grouped = ListPivot(connection, "pivot_custom_sum", LogicalType::INTEGER,
                           {{{Value("g")}, {Huge(100)}, {Value::INTEGER(0)}}});
  CheckPivotExport(connection, *grouped, {Value("g"), Huge(100), Huge(99)});
  connection.Rollback();
}

TEST(SqlExportPlanPivotTest, RejectsVolatileAndFallibleDefaults) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  for (auto name : {"fallible_default", "volatile_default"}) {
    SCOPED_TRACE(name);
    auto plan = ListPivot(connection, name, LogicalType::VARCHAR,
                          {{{}, {Value::BIGINT(100)}, {Value::INTEGER(0)}}});
    auto copy = plan->Copy();
    for (LogicalOperator* candidate :
         {static_cast<LogicalOperator*>(plan.get()), copy.get()}) {
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *candidate);
      ASSERT_TRUE(exported.HasError());
      ASSERT_EQ(exported.GetIssues().size(), 1);
      const auto& issue = exported.GetIssues().front();
      EXPECT_EQ(issue.code,
                LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
      EXPECT_TRUE(absl::StrContains(issue.message, "before query execution"));
    }
  }
  connection.Rollback();
}

}  // namespace duckdb::plan_test
