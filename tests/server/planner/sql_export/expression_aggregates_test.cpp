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

#include <array>
#include <cmath>
#include <cstring>
#include <functional>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/expression.hpp"

namespace duckdb::expression_test {

using irs::utils::downCast;

TEST(SqlExportExpressionAggregatesTest,
     RetainsLogicalSUMIdentityAcrossSpecializationAndSerialization) {
  for (bool decimal : {false, true}) {
    SCOPED_TRACE(decimal);

    Connection connection;
    auto type = decimal ? LogicalType::DECIMAL(9, 2) : LogicalType::INTEGER;
    auto result_type =
      decimal ? LogicalType::DECIMAL(38, 2) : LogicalType::HUGEINT;
    connection
      .Query("CREATE TEMP TABLE aggregate_values(i " + type.ToString() + ")")
      ->ThrowIfError();
    connection
      .Query(decimal
               ? "INSERT INTO aggregate_values VALUES (1.25), (2.50)"
               : "INSERT INTO aggregate_values VALUES (1), (2), (2), (NULL)")
      ->ThrowIfError();
    connection.Query("SET disabled_optimizers='compressed_materialization'")
      ->ThrowIfError();
    sdb::test::BeginStatement(*connection.context);
    auto plan = OptimizeExportQuery(
      connection, "SELECT sum(i) FROM aggregate_values WHERE i % 2 < 2");
    auto expression = FindExpression(*plan, [](const Expression& candidate) {
      return candidate.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE;
    });
    ASSERT_TRUE(expression);
    auto& aggregate = downCast<BoundAggregateExpression>(*expression);
    if (!decimal) {
      auto implementation = GetBuiltinAggregateFunction(
        *connection.context, "sum_no_overflow", std::array{type});
      ASSERT_TRUE(aggregate.Function().GetCallbacks() ==
                  implementation->GetCallbacks());
      ASSERT_TRUE(aggregate.Function().GetCallbacks() !=
                  aggregate.Function().GetDefinition()->GetCallbacks());
    }
    auto& column =
      downCast<BoundColumnRefExpression>(*aggregate.GetChildren()[0]);
    auto context = ResolveBinding(column.Binding(), {Identifier("i")},
                                  column.GetReturnType());
    auto restored = BinaryRoundTrip(*connection.context, aggregate);
    for (auto candidate : std::vector<std::reference_wrapper<const Expression>>{
           *expression, *restored}) {
      auto& bound = downCast<BoundAggregateExpression>(candidate.get());
      ASSERT_TRUE(bound.Function().GetName() == "sum_no_overflow");
      ASSERT_TRUE(bound.Function().GetDefinition());
      ASSERT_TRUE(bound.Function().GetDefinition()->GetName() == "sum");
      ASSERT_TRUE(bound.Function().GetLogicalArguments() ==
                  std::vector<LogicalType>{type});
      ASSERT_TRUE(bound.Function().GetLogicalReturnType() == result_type);
      ASSERT_TRUE(bound.GetReturnType() == result_type);
      auto exported = BoundExpressionSQLExporter::Export(bound, context);
      ASSERT_TRUE(exported.IsSuccess());
      if (decimal) {
        auto& cast = downCast<CastExpression>(*exported.GetValue());
        ASSERT_TRUE(cast.GetTargetType()->Equals(
          *TypeExpression::FromLogicalType(result_type)));
        ASSERT_TRUE(downCast<FunctionExpression>(cast.Child()).FunctionName() ==
                    "sum");
      } else {
        ASSERT_TRUE(
          downCast<FunctionExpression>(*exported.GetValue()).FunctionName() ==
          "sum");
      }
    }
    connection.Rollback();
  }
}

TEST(SqlExportExpressionAggregatesTest,
     AggregateSQLClausesRetainLogicalResultAnnotations) {
  Connection connection;
  connection
    .Query(
      "CREATE TEMP TABLE clause_values(v VARCHAR); INSERT INTO clause_values "
      "VALUES "
      "('A'),('a')")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  LogicalPlanVerificationPath path;
  path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;
  auto plan = BindExportQuery(connection, "SELECT last(v) FROM clause_values");
  auto expression = FindExpression(*plan, [](const Expression& candidate) {
    return candidate.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE;
  });
  ASSERT_TRUE(expression);
  for (bool binary : {false, true}) {
    auto copy = binary ? BinaryRoundTrip(*connection.context, *expression)
                       : expression->Copy();
    auto& aggregate = downCast<BoundAggregateExpression>(*copy);
    auto& column =
      downCast<BoundColumnRefExpression>(*aggregate.GetChildren()[0]);
    auto context = ResolveBinding(column.Binding(), {Identifier("v")},
                                  column.GetReturnType());
    auto call = BoundExpressionSQLExporter::ExportAggregateCallAtPath(
      aggregate, context, path);
    ASSERT_TRUE(call.IsSuccess());
    ASSERT_TRUE(call.GetValue()->GetExpressionClass() ==
                ExpressionClass::FUNCTION);
    ASSERT_TRUE(call.GetValue()->GetQualifiedName() ==
                QualifiedName(Identifier("last")));
    auto direct = connection.Query("SELECT (" + call.GetValue()->ToString() +
                                   ")='A' FROM clause_values");
    direct->ThrowIfError();
    ASSERT_TRUE(direct->Collection().GetValue(0, 0) == Value::BOOLEAN(false));
    aggregate.SetReturnType(LogicalType::VARCHAR_COLLATION("nocase"));
    auto rejected = BoundExpressionSQLExporter::ExportAggregateCallAtPath(
      aggregate, context, path);
    ASSERT_TRUE(rejected.HasError());
    ASSERT_TRUE(rejected.GetIssues()[0].construct ==
                LogicalPlanVerificationConstructIdentity::ExportFeature(
                  "aggregate_call_result_type"));
    auto ordinary = BoundExpressionSQLExporter::Export(aggregate, context);
    ASSERT_TRUE(ordinary.IsSuccess());
    auto annotated =
      connection.Query("SELECT (" + ordinary.GetValue()->ToString() +
                       ")='A' FROM clause_values");
    annotated->ThrowIfError();
    ASSERT_TRUE(annotated->Collection().GetValue(0, 0) == Value::BOOLEAN(true));
  }
  const ColumnBinding binding(TableIndex(1), ProjectionIndex(0));
  for (const auto& type :
       {LogicalType::VARCHAR_COLLATION("nocase"),
        LogicalType::LIST(LogicalType::VARCHAR_COLLATION("nocase")),
        LogicalType::STRUCT(
          {{Identifier("v"), LogicalType::VARCHAR_COLLATION("nocase")}})}) {
    auto definition = GetBuiltinAggregateFunction(*connection.context, "last",
                                                  std::array{type});
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(
      std::make_unique<BoundColumnRefExpression>(type, binding));
    FunctionBinder binder(*connection.context);
    auto aggregate =
      binder.BindAggregateFunction(definition, std::move(arguments));
    auto context = ResolveBinding(binding, {Identifier("v")}, type);
    for (idx_t generation = 0; generation < 3; generation++) {
      auto call = BoundExpressionSQLExporter::ExportAggregateCallAtPath(
        *aggregate, context, path);
      ASSERT_TRUE(call.IsSuccess());
      ASSERT_TRUE(call.GetValue()->GetExpressionClass() ==
                  ExpressionClass::FUNCTION);
      ASSERT_TRUE(aggregate->GetReturnType().EqualsIncludingCollation(type));
      ASSERT_TRUE(
        aggregate->Function().GetLogicalReturnType().EqualsIncludingCollation(
          type));
      aggregate = irs::utils::downCast<BoundAggregateExpression>(
        BinaryRoundTrip(*connection.context, *aggregate));
    }
  }
  connection.Rollback();
}

}  // namespace duckdb::expression_test
