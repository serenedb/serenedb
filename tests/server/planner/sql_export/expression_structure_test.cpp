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
#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/default.hpp"
#include "server/planner/expression/expanded.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression/lambdaref.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/expression/unnest.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/expression.hpp"

namespace duckdb::expression_test {

using irs::utils::downCast;

template<int32_t OFFSET>
struct OffsetCastOperation {
  template<typename SOURCE_TYPE, typename TARGET_TYPE>
  static TARGET_TYPE Operation(SOURCE_TYPE input) {
    return static_cast<TARGET_TYPE>(input + OFFSET);
  }
};

static bool IntegerToBigintPlusOne(Vector& source, Vector& result, idx_t count,
                                   CastParameters& parameters) {
  return VectorCastHelpers::TemplatedCastLoop<int32_t, int64_t,
                                              OffsetCastOperation<1>>(
    source, result, count, parameters);
}

static bool StringToIntegerEight(Vector&, Vector& result, idx_t count,
                                 CastParameters&) {
  result.Reference(Value::INTEGER(8), count_t(count));
  return true;
}

static idx_t cast_bind_calls = 0;

static BoundCastInfo CountCastBinding(BindCastInput&, const LogicalType&,
                                      const LogicalType&) {
  cast_bind_calls++;
  return BoundCastInfo(IntegerToBigintPlusOne);
}

TEST(SqlExportExpressionStructureTest, ResolvesColumnsOnlyByBinding) {
  auto left_binding = ColumnBinding(TableIndex(10), ProjectionIndex(0));
  auto right_binding = ColumnBinding(TableIndex(11), ProjectionIndex(0));
  auto left = std::make_unique<BoundColumnRefExpression>(
    Identifier("duplicate_alias"), LogicalType::INTEGER, left_binding);
  auto right = std::make_unique<BoundColumnRefExpression>(
    Identifier("duplicate_alias"), LogicalType::INTEGER, right_binding);
  auto comparison = BoundComparisonExpression::Create(
    ExpressionType::COMPARE_LESSTHAN, std::move(left), std::move(right));
  BoundExpressionSQLExportContext context;
  context.resolve_binding = [=](const ColumnBinding& binding)
    -> std::optional<ResolvedSQLColumnReference> {
    if (binding == left_binding) {
      return ResolvedSQLColumnReference{
        {Identifier("src"), Identifier("select")}, LogicalType::INTEGER};
    }
    if (binding == right_binding) {
      return ResolvedSQLColumnReference{
        {Identifier("src"), Identifier("Mixed Case")}, LogicalType::INTEGER};
    }
    return {};
  };
  auto result = BoundExpressionSQLExporter::Export(*comparison, context);
  ASSERT_TRUE(result.IsSuccess());
  ASSERT_TRUE(result.GetValue()->GetExpressionClass() ==
              ExpressionClass::COMPARISON);
  auto& parsed = downCast<ComparisonExpression>(*result.GetValue());
  ASSERT_TRUE(
    (downCast<ColumnRefExpression>(parsed.Left()).ColumnNames() ==
     std::vector<Identifier>{Identifier("src"), Identifier("select")}));
  ASSERT_TRUE(
    (downCast<ColumnRefExpression>(parsed.Right()).ColumnNames() ==
     std::vector<Identifier>{Identifier("src"), Identifier("Mixed Case")}));

  Connection connection;
  RequireRoundTrip(
    connection, *comparison, context,
    " FROM (SELECT 11 AS \"select\", 22 AS \"Mixed Case\") AS src",
    "src.\"select\" < src.\"Mixed Case\"");

  BoundColumnRefExpression missing(Identifier("usable_alias"),
                                   LogicalType::INTEGER, left_binding);
  BoundExpressionSQLExportContext missing_context;
  auto missing_result =
    BoundExpressionSQLExporter::Export(missing, missing_context);
  LogicalPlanVerificationPath standalone_path;
  standalone_path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;
  RequireIssue(missing_result,
               LogicalPlanVerificationIssueCode::INVALID_BINDING,
               standalone_path);
  ASSERT_TRUE(missing_result.GetIssues()[0].facts.size() == 2);

  auto wrong_type =
    ResolveBinding(left_binding, {Identifier("src"), Identifier("select")},
                   LogicalType::BIGINT);
  auto mismatch = BoundExpressionSQLExporter::Export(missing, wrong_type);
  RequireIssue(mismatch, LogicalPlanVerificationIssueCode::TYPE_MISMATCH,
               standalone_path);
  auto& type_mismatch = *mismatch.GetIssues()[0].construct->type_mismatch;
  ASSERT_TRUE(type_mismatch.expected_type == LogicalType::BIGINT);
  ASSERT_TRUE(type_mismatch.actual_type == LogicalType::INTEGER);

  BoundColumnRefExpression correlated(LogicalType::INTEGER, left_binding, 1);
  auto correlated_result =
    BoundExpressionSQLExporter::Export(correlated, context);
  RequireIssue(correlated_result,
               LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE,
               standalone_path);
  ASSERT_TRUE(*correlated_result.GetIssues()[0].construct->identifier ==
              "correlated_column_reference");
}

TEST(SqlExportExpressionStructureTest, ComposesDeterministicExpressionPaths) {
  auto binding = ColumnBinding(TableIndex(20), ProjectionIndex(3));
  auto expression = BoundComparisonExpression::Create(
    ExpressionType::COMPARE_EQUAL,
    std::make_unique<BoundColumnRefExpression>(LogicalType::INTEGER, binding),
    std::make_unique<BoundColumnRefExpression>(LogicalType::INTEGER, binding));
  BoundExpressionSQLExportContext context;
  LogicalPlanVerificationPath root;
  root.root = LogicalPlanVerificationPathRoot::LOGICAL_PLAN;
  root.components.push_back(LogicalPlanVerificationPathComponent{
    LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 2});
  root.components.push_back(LogicalPlanVerificationPathComponent{
    LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 4});
  auto result =
    BoundExpressionSQLExporter::ExportAtPath(*expression, context, root);
  ASSERT_TRUE(result.IsValid());
  ASSERT_TRUE(result.HasError());
  ASSERT_TRUE(result.GetIssues().size() == 2);
  for (idx_t child_index = 0; child_index < 2; child_index++) {
    auto expected = root;
    expected.components.push_back(LogicalPlanVerificationPathComponent{
      LogicalPlanVerificationPathComponentType::EXPRESSION_CHILD, child_index});
    ASSERT_TRUE(result.GetIssues()[child_index].path ==
                std::optional<LogicalPlanVerificationPath>(expected));
  }
}

TEST(SqlExportExpressionStructureTest, ReconstructsRegisteredCasts) {
  BoundExpressionSQLExportContext context;

  Connection registered_connection;
  auto& loader = CastFunctionSet::Get();
  auto previous = std::exchange(loader, CastFunctionSet{});
  auto restore = absl::MakeCleanup([&] { loader = std::move(previous); });
  loader.RegisterCastFunction(LogicalType::INTEGER, LogicalType::BIGINT,
                              BoundCastInfo(IntegerToBigintPlusOne), 0);
  auto registered = BoundCastExpression::AddCastToType(
    *registered_connection.context, Constant(Value::INTEGER(7)),
    LogicalType::BIGINT);
  ASSERT_TRUE(ExpressionExecutor::EvaluateScalar(*registered_connection.context,
                                                 *registered) ==
              Value::BIGINT(8));
  auto exported = BoundExpressionSQLExporter::Export(*registered, context);
  ASSERT_TRUE(exported.IsSuccess());
  auto rebound =
    registered_connection.Query("SELECT " + exported.GetValue()->ToString());
  ASSERT_FALSE(rebound->HasError());
  ASSERT_TRUE(rebound->GetTypes() ==
              std::vector<LogicalType>{LogicalType::BIGINT});
  ASSERT_TRUE(rebound->Collection().GetValue(0, 0) == Value::BIGINT(8));

  auto default_direct = BoundCastExpression::AddSessionFreeCastToType(
    Constant(Value::INTEGER(7)), LogicalType::BIGINT);
  auto default_direct_result =
    BoundExpressionSQLExporter::Export(*default_direct, context);
  ASSERT_TRUE(default_direct_result.HasError());
  ASSERT_TRUE(*default_direct_result.GetIssues()[0].construct->identifier ==
              "default_cast_binding");

  Connection unrelated_connection;

  BoundExpressionSQLExportContext unrelated_context;

  auto default_unrelated = BoundCastExpression::AddSessionFreeCastToType(
    Constant(Value("7")), LogicalType::INTEGER);
  auto default_unrelated_result =
    BoundExpressionSQLExporter::Export(*default_unrelated, unrelated_context);
  ASSERT_TRUE(default_unrelated_result.IsSuccess());
  auto unrelated_rebound = unrelated_connection.Query(
    "SELECT " + default_unrelated_result.GetValue()->ToString());
  unrelated_rebound->ThrowIfError();
  ASSERT_TRUE(unrelated_rebound->Collection().GetValue(0, 0) ==
              Value::INTEGER(7));

  for (auto nested_types : std::vector<std::pair<LogicalType, LogicalType>>{
         {LogicalType::LIST(LogicalType::INTEGER),
          LogicalType::LIST(LogicalType::BIGINT)},
         {LogicalType::ARRAY(LogicalType::INTEGER, 2),
          LogicalType::ARRAY(LogicalType::BIGINT, 2)},
         {LogicalType::STRUCT({{"v", LogicalType::INTEGER}}),
          LogicalType::STRUCT({{"v", LogicalType::BIGINT}})},
         {LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER),
          LogicalType::MAP(LogicalType::VARCHAR, LogicalType::BIGINT)},
         {LogicalType::UNION({{"v", LogicalType::INTEGER}}),
          LogicalType::UNION({{"v", LogicalType::BIGINT}})}}) {
    SCOPED_TRACE(nested_types.first.ToString());
    auto nested = BoundCastExpression::AddSessionFreeCastToType(
      Constant(Value(nested_types.first)), nested_types.second);
    auto rejected = BoundExpressionSQLExporter::Export(*nested, context);
    ASSERT_TRUE(rejected.HasError());
    ASSERT_TRUE(*rejected.GetIssues()[0].construct->identifier ==
                "default_cast_binding");
  }

  auto list = Value::LIST(LogicalType::VARCHAR,
                          {Value("7"), Value(LogicalType::VARCHAR)});
  auto unrelated_list = BoundCastExpression::AddSessionFreeCastToType(
    Constant(list), LogicalType::LIST(LogicalType::INTEGER));
  auto list_export =
    BoundExpressionSQLExporter::Export(*unrelated_list, context);
  ASSERT_TRUE(list_export.IsSuccess());
  auto list_result =
    registered_connection.Query("SELECT " + list_export.GetValue()->ToString());
  list_result->ThrowIfError();
  ASSERT_TRUE(list_result->Collection().GetValue(0, 0) ==
              ExpressionExecutor::EvaluateScalar(*registered_connection.context,
                                                 *unrelated_list));

  auto union_type = LogicalType::UNION(
    {{"small", LogicalType::INTEGER}, {"big", LogicalType::BIGINT}});
  auto union_cast = BoundCastExpression::AddSessionFreeCastToType(
    Constant(Value::INTEGER(7)), union_type);
  ASSERT_TRUE(ExpressionExecutor::EvaluateScalar(*registered_connection.context,
                                                 *union_cast)
                .type() == union_type);
  auto union_export = BoundExpressionSQLExporter::Export(*union_cast, context);
  ASSERT_TRUE(union_export.HasError());
  ASSERT_TRUE(*union_export.GetIssues()[0].construct->identifier ==
              "default_cast_binding");
  auto ambiguous_union = registered_connection.Query(
    "SELECT CAST(7 AS UNION(small INTEGER, big BIGINT))");
  ASSERT_TRUE(ambiguous_union->HasError());
}

TEST(SqlExportExpressionStructureTest,
     DefaultCastChecksDoNotInvokeCustomBindCallbacks) {
  Connection connection;
  auto& loader = CastFunctionSet::Get();
  auto previous = std::exchange(loader, CastFunctionSet{});
  auto restore = absl::MakeCleanup([&] { loader = std::move(previous); });
  loader.RegisterCastFunction(LogicalType::INTEGER, LogicalType::BIGINT,
                              CountCastBinding, 0);
  const auto& casts = CastFunctionSet::Get();
  cast_bind_calls = 0;
  ASSERT_TRUE(
    casts.CanOverrideDefaultCast(LogicalType::INTEGER, LogicalType::BIGINT));
  ASSERT_TRUE(
    casts.CanOverrideDefaultCast(LogicalType::LIST(LogicalType::INTEGER),
                                 LogicalType::LIST(LogicalType::BIGINT)));
  ASSERT_FALSE(
    casts.CanOverrideDefaultCast(LogicalType::INTEGER, LogicalType::INTEGER));
  ASSERT_FALSE(
    casts.CanOverrideDefaultCast(LogicalType::VARCHAR, LogicalType::INTEGER));
  ASSERT_TRUE(cast_bind_calls == 0);
  auto bound = BoundCastExpression::AddCastToType(
    *connection.context, Constant(Value::INTEGER(7)), LogicalType::BIGINT);
  ASSERT_TRUE(cast_bind_calls == 1);
  ASSERT_TRUE(ExpressionExecutor::EvaluateScalar(*connection.context, *bound) ==
              Value::BIGINT(8));

  loader.RegisterCastFunction(LogicalType::VARCHAR, LogicalType::INTEGER,
                              CountCastBinding, 0);
  auto enum_result = connection.Query("SELECT '7'::ENUM('7')");
  enum_result->ThrowIfError();
  cast_bind_calls = 0;
  ASSERT_TRUE(casts.CanOverrideDefaultCast(enum_result->GetTypes()[0],
                                           LogicalType::INTEGER));
  ASSERT_TRUE(cast_bind_calls == 0);

  loader.RegisterCastFunction(LogicalType::LIST(LogicalType::ANY),
                              LogicalType::VARCHAR, CountCastBinding, 0);
  ASSERT_TRUE(casts.CanOverrideDefaultCast(
    LogicalType::LIST(LogicalType::DOUBLE), LogicalType::VARCHAR));
  ASSERT_TRUE(cast_bind_calls == 0);
}

TEST(SqlExportExpressionStructureTest,
     DefaultVARIANTCastsRetainRuntimeBindingProtection) {
  Connection connection;
  auto& loader = CastFunctionSet::Get();
  auto previous = std::exchange(loader, CastFunctionSet{});
  auto restore = absl::MakeCleanup([&] { loader = std::move(previous); });
  loader.RegisterCastFunction(LogicalType::VARCHAR, LogicalType::INTEGER,
                              BoundCastInfo(StringToIntegerEight), 0);
  auto value = Value("7").DefaultCastAs(LogicalType::VARIANT());
  auto original = BoundCastExpression::AddSessionFreeCastToType(
    Constant(value), LogicalType::INTEGER);
  auto rebound = BoundCastExpression::AddCastToType(
    *connection.context, Constant(value), LogicalType::INTEGER);
  ASSERT_TRUE(ExpressionExecutor::EvaluateScalar(
                *connection.context, *original) == Value::INTEGER(7));
  ASSERT_TRUE(ExpressionExecutor::EvaluateScalar(
                *connection.context, *rebound) == Value::INTEGER(8));
  BoundExpressionSQLExportContext context;

  auto exported = BoundExpressionSQLExporter::Export(*original, context);
  ASSERT_TRUE(exported.HasError());
  ASSERT_TRUE(*exported.GetIssues()[0].construct->identifier ==
              "default_cast_binding");
  ASSERT_TRUE(CastFunctionSet::Get().CanOverrideDefaultCast(
    LogicalType::LIST(LogicalType::VARIANT()),
    LogicalType::LIST(LogicalType::INTEGER)));

  loader = CastFunctionSet{};
  Connection default_connection;

  auto safe_export = BoundExpressionSQLExporter::Export(*original, context);
  SCOPED_TRACE((safe_export.HasError() ? safe_export.GetIssues()[0].message
                                       : std::string()));
  ASSERT_TRUE(safe_export.IsSuccess());
  auto result =
    default_connection.Query("SELECT " + safe_export.GetValue()->ToString());
  result->ThrowIfError();
  ASSERT_TRUE(result->Collection().GetValue(0, 0) == Value::INTEGER(7));
}

TEST(SqlExportExpressionStructureTest, RejectsTRYAroundVolatileChildren) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  BoundExpressionSQLExportContext context;
  LogicalPlanVerificationPath path;
  path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;

  auto random_plan = BindExportQuery(connection, "SELECT random()");
  auto random = FindExpression(*random_plan, [](const Expression& expression) {
    return expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
           expression.IsVolatile() &&
           downCast<BoundFunctionExpression>(expression).Function().GetName() ==
             "random";
  });
  ASSERT_TRUE(random);
  BoundOperatorExpression volatile_try(ExpressionType::OPERATOR_TRY,
                                       LogicalType::DOUBLE);
  volatile_try.GetChildrenMutable().push_back(random->Copy());
  auto volatile_result =
    BoundExpressionSQLExporter::Export(volatile_try, context);
  RequireIssue(volatile_result,
               LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE,
               path);
  ASSERT_TRUE(*volatile_result.GetIssues()[0].construct->identifier ==
              "try_volatile_child");
  connection.Rollback();
}

TEST(SqlExportExpressionStructureTest, DropsPlanLocalTableFilterHints) {
  auto filter = CreateOptionalFilterExpression(
    BoundComparisonExpression::Create(
      ExpressionType::COMPARE_LESSTHAN,
      std::make_unique<BoundReferenceExpression>(LogicalType::INTEGER, 0),
      std::make_unique<BoundConstantExpression>(Value::INTEGER(10))),
    LogicalType::INTEGER);
  BoundExpressionSQLExportContext standalone;
  ASSERT_TRUE(
    BoundExpressionSQLExporter::Export(*filter, standalone).HasError());
  BoundExpressionSQLExportContext plan_context;
  plan_context.discard_optimizer_metadata = true;
  auto exported = BoundExpressionSQLExporter::Export(*filter, plan_context);
  ASSERT_TRUE(exported.IsSuccess());
  ASSERT_TRUE(exported.GetValue()->GetExpressionClass() ==
              ExpressionClass::CONSTANT);
  ASSERT_TRUE(exported.GetValue()->Equals(*ConstantExpression::Boolean(true)));
}

TEST(SqlExportExpressionStructureTest,
     RejectsRepeatedVolatileExclusiveBETWEENInput) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);

  auto random_plan = OptimizeExportQuery(connection, "SELECT random()");
  auto random_expression = FindExpression(*random_plan, [](const Expression&
                                                             expression) {
    return expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
           downCast<BoundFunctionExpression>(expression).Function().GetName() ==
             "random";
  });
  ASSERT_TRUE(random_expression);
  auto volatile_between = BoundBetweenExpression::Create(
    random_expression->Copy(), Constant(Value::DOUBLE(0)),
    Constant(Value::DOUBLE(1)), false, false);
  BoundExpressionSQLExportContext empty_context;
  auto volatile_result =
    BoundExpressionSQLExporter::Export(*volatile_between, empty_context);
  ASSERT_TRUE(volatile_result.HasError());
  ASSERT_TRUE(volatile_result.GetIssues()[0].code ==
              LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
  ASSERT_TRUE(*volatile_result.GetIssues()[0].construct->identifier ==
              "exclusive_between_input_evaluation");
  connection.Rollback();
}

TEST(SqlExportExpressionStructureTest, RejectsDeferredExpressionKinds) {
  BoundExpressionSQLExportContext context;
  LogicalPlanVerificationPath path;
  path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;
  std::vector<std::unique_ptr<Expression>> deferred;
  deferred.push_back(
    std::make_unique<BoundDefaultExpression>(LogicalType::INTEGER));
  deferred.push_back(
    std::make_unique<BoundParameterExpression>(Identifier("1")));
  deferred.push_back(std::make_unique<BoundReferenceExpression>(
    LogicalType::INTEGER, storage_t(0)));
  deferred.push_back(
    std::make_unique<BoundSubqueryExpression>(LogicalType::INTEGER));
  deferred.push_back(std::make_unique<BoundWindowExpression>(
    LogicalType::INTEGER, nullptr, nullptr, nullptr));
  deferred.push_back(
    std::make_unique<BoundUnnestExpression>(LogicalType::INTEGER));
  deferred.push_back(std::make_unique<BoundLambdaExpression>(
    ExpressionType::LAMBDA, LogicalType::INTEGER, Constant(Value::INTEGER(1)),
    1));
  deferred.push_back(std::make_unique<BoundLambdaRefExpression>(
    LogicalType::INTEGER, ColumnBinding(TableIndex(1), ProjectionIndex(0)), 0));
  for (auto& expression : deferred) {
    RequireIssue(BoundExpressionSQLExporter::Export(*expression, context),
                 LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPRESSION,
                 path);
  }

  std::vector<std::unique_ptr<Expression>> expanded_children;
  expanded_children.push_back(Constant(Value::INTEGER(1)));
  BoundExpandedExpression expanded(std::move(expanded_children));
  RequireIssue(BoundExpressionSQLExporter::Export(expanded, context),
               LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT, path);
}

TEST(SqlExportExpressionStructureTest,
     OwnsOutputsAndPropagatesResolverExceptions) {
  auto success = [] {
    BoundConstantExpression expression(Value::SMALLINT(9));
    BoundExpressionSQLExportContext context;
    return BoundExpressionSQLExporter::Export(expression, context);
  }();
  ASSERT_TRUE(success.IsSuccess());
  ASSERT_TRUE(
    downCast<CastExpression>(*success.GetValue())
      .GetTargetType()
      ->Equals(*TypeExpression::FromLogicalType(LogicalType::SMALLINT)));

  auto failure = [] {
    BoundColumnRefExpression expression(
      LogicalType::INTEGER, ColumnBinding(TableIndex(88), ProjectionIndex(7)));
    BoundExpressionSQLExportContext context;
    return BoundExpressionSQLExporter::Export(expression, context);
  }();
  ASSERT_TRUE(failure.HasError());
  ASSERT_TRUE(failure.GetIssues()[0].facts.size() == 2);

  BoundColumnRefExpression expression(
    LogicalType::INTEGER, ColumnBinding(TableIndex(1), ProjectionIndex(0)));
  BoundExpressionSQLExportContext throwing_context;
  throwing_context.resolve_binding =
    [](const ColumnBinding&) -> std::optional<ResolvedSQLColumnReference> {
    throw InvalidInputException("synthetic resolver failure");
  };
  ASSERT_THROW(BoundExpressionSQLExporter::Export(expression, throwing_context),
               InvalidInputException);
}

}  // namespace duckdb::expression_test
