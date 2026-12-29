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
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/bound_parameter_map.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/expression.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb::expression_test {

using irs::utils::downCast;

static void RequireFunctionIssue(const ExportResult& result,
                                 LogicalPlanVerificationIssueCode code,
                                 const LogicalPlanVerificationPath& path,
                                 const Identifier& name,
                                 const std::vector<LogicalType>& arguments,
                                 const LogicalType& return_type) {
  RequireIssue(result, code, path);
  auto& issue = result.GetIssues()[0];
  ASSERT_TRUE(issue.construct);
  ASSERT_TRUE(issue.construct->type ==
              LogicalPlanVerificationConstructType::FUNCTION);
  ASSERT_TRUE(issue.construct->function);
  auto& identity = *issue.construct->function;

  ASSERT_TRUE(identity.name == name.GetIdentifierName());
  ASSERT_TRUE(identity.arguments == arguments);
  ASSERT_TRUE(identity.return_type == return_type);
}

class OpaqueSQLFunctionData : public FunctionData {
 public:
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<OpaqueSQLFunctionData>();
  }

  bool Equals(const FunctionData&) const final { return true; }
};

static std::unique_ptr<FunctionData> BindOpaqueSQLFunction(
  BindScalarFunctionInput&) {
  return std::make_unique<OpaqueSQLFunctionData>();
}

static std::unique_ptr<FunctionData> BindOpaqueSQLAggregate(
  BindAggregateFunctionInput&) {
  return std::make_unique<OpaqueSQLFunctionData>();
}

static std::unique_ptr<FunctionData> BindDropLastScalarArgument(
  BindScalarFunctionInput& input) {
  input.GetBoundFunction().GetArguments().pop_back();
  input.GetArguments().pop_back();
  return std::make_unique<OpaqueSQLFunctionData>();
}

static std::unique_ptr<FunctionData> BindDropLastAggregateArgument(
  BindAggregateFunctionInput& input) {
  input.GetBoundFunction().GetArguments().pop_back();
  return std::make_unique<OpaqueSQLFunctionData>();
}

static std::unique_ptr<ParsedExpression> PositionalSQLUnbind(
  FunctionUnbindInput& input) {
  return FunctionExpression::Builtin(input.expression.Function().GetName(),
                                     std::move(input.children));
}

static std::unique_ptr<ParsedExpression> DeclineSQLUnbind(
  FunctionUnbindInput&) {
  return nullptr;
}

struct SubtractOperation {
  template<typename LEFT_TYPE, typename RIGHT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(LEFT_TYPE left, RIGHT_TYPE right) {
    return left - right;
  }
};

template<int64_t FINAL_OFFSET>
struct SyntheticSumOperation {
  static bool IgnoreNull() { return true; }

  static void Initialize(int64_t& state) { state = 0; }

  template<typename INPUT_TYPE, typename STATE_TYPE, typename OP>
  static void Operation(STATE_TYPE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    state += input;
  }

  template<typename INPUT_TYPE, typename STATE_TYPE, typename OP>
  static void ConstantOperation(STATE_TYPE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput&, idx_t count) {
    state += input * static_cast<INPUT_TYPE>(count);
  }

  template<typename STATE_TYPE, typename OP>
  static void Combine(const STATE_TYPE& source, STATE_TYPE& target,
                      AggregateInputData&) {
    target += source;
  }

  template<typename RESULT_TYPE, typename STATE_TYPE>
  static void Finalize(STATE_TYPE& state, RESULT_TYPE& target,
                       AggregateFinalizeData&) {
    target = static_cast<RESULT_TYPE>(state + FINAL_OFFSET);
  }
};

static AggregateFunction SyntheticSum(const Identifier& name, int64_t offset) {
  auto result = offset == 0
                  ? AggregateFunction::UnaryAggregate<int64_t, int32_t, int64_t,
                                                      SyntheticSumOperation<0>>(
                      LogicalType::INTEGER, LogicalType::BIGINT)
                  : AggregateFunction::UnaryAggregate<int64_t, int32_t, int64_t,
                                                      SyntheticSumOperation<1>>(
                      LogicalType::INTEGER, LogicalType::BIGINT);
  result.SetName(name);
  return result;
}

static Value EvaluateAggregate(const BoundAggregateExpression& expression,
                               const Value& input_value = Value::INTEGER(7)) {
  auto& function = expression.Function();
  AggregateStateInput state_input(function, expression.BindInfo().get());
  auto state = std::make_unique_for_overwrite<data_t[]>(
    function.GetStateSizeCallback()(state_input));
  data_ptr_t state_ptr = state.get();
  function.GetStateInitCallback()(state_input, &state_ptr, 1);
  Vector input(input_value, count_t(1));
  Vector state_vector(Value::POINTER(CastPointerToValue(state.get())),
                      count_t(1));
  ArenaAllocator allocator(Allocator::DefaultAllocator());
  AggregateInputData update_input(function, expression.BindInfo().get(),
                                  allocator);
  function.GetStateUpdateCallback()(&input, update_input, 1, state_vector, 1);
  Vector result(expression.GetReturnType());
  AggregateFinalizeInputData finalize_input(
    function, expression.BindInfo().get(), allocator);
  function.GetStateFinalizeCallback()(state_vector, finalize_input, result, 1,
                                      0);
  return result.GetValue(0);
}

using InvocationArguments = std::vector<std::unique_ptr<Expression>>;

static void RegisterSQLExportFunctions(BuiltinFunctions& loader) {
  const Identifier name("incremental_sql_identity");
  auto make_function = [&](const LogicalType& type) {
    return ScalarFunction(name, {type}, type, ScalarFunction::NopFunction);
  };
  loader.AddFunction(make_function(LogicalType::INTEGER));
  loader.AddFunction(make_function(LogicalType::BIGINT));
  ScalarFunctionSet additions(name);
  additions.AddFunction(make_function(LogicalType::SMALLINT));
  auto renamed = make_function(LogicalType::VARCHAR);
  renamed.SetName(Identifier("noncanonical_name"));
  additions.AddFunction(std::move(renamed));
  loader.AddFunction(std::move(additions));
  loader.AddFunction(ScalarFunction(
    Identifier("ordinary_bound_scalar"),
    {LogicalType::INTEGER, LogicalType::INTEGER}, LogicalType::INTEGER,
    ScalarFunction::NopFunction, BindOpaqueSQLFunction));
  loader.AddFunction(ScalarFunction(
    Identifier("lost_scalar_argument"),
    {LogicalType::INTEGER, LogicalType::INTEGER}, LogicalType::INTEGER,
    ScalarFunction::NopFunction, BindDropLastScalarArgument));
  auto ordinary_sum = SyntheticSum(Identifier("ordinary_bound_sum"), 0);
  ordinary_sum.SetBindCallback(BindOpaqueSQLAggregate);
  loader.AddFunction(std::move(ordinary_sum));
  auto lost_sum = SyntheticSum(Identifier("lost_sum_argument"), 0);
  lost_sum.GetSignature().AddParameter(LogicalType::INTEGER);
  lost_sum.SetBindCallback(BindDropLastAggregateArgument);
  loader.AddFunction(std::move(lost_sum));
  loader.AddFunction(ScalarFunction(
    Identifier("export_+"), {LogicalType::INTEGER, LogicalType::INTEGER},
    LogicalType::INTEGER,
    ScalarFunction::BinaryFunction<int32_t, int32_t, int32_t,
                                   SubtractOperation>));
  ScalarFunction function("throwing_deserializer", {LogicalType::INTEGER},
                          LogicalType::INTEGER, ScalarFunction::NopFunction);
  function.SetSerializeCallback([](Serializer&,
                                   const optional_ptr<FunctionData>,
                                   const BoundScalarFunction&) {});
  function.SetDeserializeCallback(
    [](Deserializer& deserializer,
       BoundScalarFunction&) -> std::unique_ptr<FunctionData> {
      EXPECT_TRUE(deserializer.Get<const LogicalType&>() ==
                  LogicalType::INTEGER);
      auto& children = deserializer.Get<const InvocationArguments&>();
      EXPECT_TRUE(children.size() == 1);
      EXPECT_TRUE(children.at(0)->GetReturnType() == LogicalType::INTEGER);
      throw InvalidInputException("Synthetic deserialization failure");
    });
  loader.AddFunction(std::move(function));
}
SDB_TEST_FUNCTIONS kSQLExportFunctions{"SQLExportFunctions",
                                       &RegisterSQLExportFunctions};

TEST(SqlExportExpressionFunctionsTest,
     IncrementalScalarRegistrationPreservesLiveSQLIdentity) {
  Connection source;
  Connection target;
  const Identifier name("incremental_sql_identity");
  sdb::test::BeginStatement(*source.context);
  BoundExpressionSQLExportContext context;
  for (auto& value : {Value::INTEGER(7), Value::BIGINT(8), Value::SMALLINT(9),
                      Value("ten")}) {
    auto sql = "SELECT " + name.GetIdentifierName() + "(" +
               value.ToSQLString() + "::" + value.type().ToString() + ")";
    auto plan = BindExportQuery(source, sql);
    auto expression = FindExpression(*plan, [&](const Expression& candidate) {
      return candidate.GetExpressionClass() ==
               ExpressionClass::BOUND_FUNCTION &&
             downCast<BoundFunctionExpression>(candidate)
                 .Function()
                 .GetName() == name;
    });
    ASSERT_TRUE(expression);
    auto& function = downCast<BoundFunctionExpression>(*expression).Function();
    ASSERT_TRUE(function.GetLogicalArguments() ==
                std::vector<LogicalType>{value.type()});
    ASSERT_TRUE(function.GetLogicalReturnType() == value.type());
    auto definition = GetBuiltinScalarFunction(
      *source.context, name.GetIdentifierName(), std::array{value.type()});
    ASSERT_EQ(definition, function.GetDefinition());
    EXPECT_EQ(definition->GetName(), name);
    EXPECT_EQ(definition->GetSignature().GetParameter(0).GetType(),
              value.type());
    EXPECT_EQ(definition->GetReturnType(), value.type());
    ASSERT_TRUE(ExpressionExecutor::EvaluateScalar(*source.context,
                                                   *expression) == value);
    auto exported = BoundExpressionSQLExporter::Export(*expression, context);
    ASSERT_TRUE(exported.IsValid());
    ASSERT_TRUE(exported.IsSuccess());
    ASSERT_TRUE(exported.GetValue());
    ASSERT_TRUE(
      downCast<FunctionExpression>(*exported.GetValue()).GetQualifiedName() ==
      QualifiedName(name));
    plan.reset();
    auto rebound = target.Query("SELECT " + exported.GetValue()->ToString());
    rebound->ThrowIfError();
    ASSERT_TRUE(rebound->GetTypes() == std::vector<LogicalType>{value.type()});
    ASSERT_TRUE(rebound->RowCount() == 1);
    ASSERT_TRUE(rebound->Collection().GetValue(0, 0) == value);
  }
  ScalarFunction standalone(name, {LogicalType::INTEGER}, LogicalType::INTEGER,
                            ScalarFunction::NopFunction);
  InvocationArguments children;
  children.push_back(Constant(Value::INTEGER(-7)));
  auto bound = standalone.Bind(*source.context, std::move(children));
  ASSERT_TRUE(ExpressionExecutor::EvaluateScalar(*source.context, *bound) ==
              Value::INTEGER(-7));
  RequireRoundTrip(target, *bound, context, std::string(),
                   "incremental_sql_identity(-7::INTEGER)");
  source.Rollback();
}

TEST(SqlExportExpressionFunctionsTest, SupportsRepresentedCatalogBindState) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);

  auto bind_scalar = [&](const std::string& name) {
    auto plan = BindExportQuery(
      connection,
      "SELECT " + name + "(CAST(7 AS INTEGER), CAST(99 AS INTEGER))");
    auto expression = FindExpression(*plan, [&](const Expression& candidate) {
      return candidate.GetExpressionClass() ==
               ExpressionClass::BOUND_FUNCTION &&
             downCast<BoundFunctionExpression>(candidate)
                 .Function()
                 .GetName() == name;
    });
    EXPECT_TRUE(expression);
    return expression ? expression->Copy() : nullptr;
  };
  auto bind_aggregate = [&](
                          const std::string& name,
                          const std::string& arguments = "CAST(7 AS INTEGER)") {
    auto plan =
      BindExportQuery(connection, "SELECT " + name + "(" + arguments + ")");
    auto expression = FindExpression(*plan, [&](const Expression& candidate) {
      return candidate.GetExpressionClass() ==
               ExpressionClass::BOUND_AGGREGATE &&
             downCast<BoundAggregateExpression>(candidate)
                 .Function()
                 .GetName() == name;
    });
    EXPECT_TRUE(expression);
    return expression ? expression->Copy() : nullptr;
  };

  BoundExpressionSQLExportContext context;
  LogicalPlanVerificationPath root_path;
  root_path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;

  std::vector<std::pair<std::string, std::unique_ptr<Expression>>> represented;
  represented.emplace_back("ordinary_bound_scalar",
                           bind_scalar("ordinary_bound_scalar"));
  represented.emplace_back("ordinary_bound_sum",
                           bind_aggregate("ordinary_bound_sum"));
  for (auto& entry : represented) {
    SCOPED_TRACE(entry.first);
    ASSERT_TRUE(entry.second);
    auto& expression = *entry.second;
    const bool scalar =
      expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION;
    ASSERT_TRUE(
      (scalar ? downCast<BoundFunctionExpression>(expression).BindInfo()
              : downCast<BoundAggregateExpression>(expression).BindInfo()));
    auto result = BoundExpressionSQLExporter::Export(expression, context);
    ASSERT_TRUE(result.IsSuccess());
    ASSERT_TRUE(BoundExpressionSQLExporter::Export(*expression.Copy(), context)
                  .IsSuccess());
    ASSERT_TRUE(
      downCast<FunctionExpression>(*result.GetValue()).GetQualifiedName() ==
      QualifiedName(Identifier(entry.first)));
    const std::string oracle = entry.first + (scalar ? "(7, 99)" : "(7)");
    auto serialized = BinaryRoundTrip(*connection.context, expression);
    RequireRoundTrip(connection, *serialized, context, std::string(), oracle);
    RequireRoundTrip(connection, expression, context, std::string(), oracle);
  }

  auto lost_scalar = bind_scalar("lost_scalar_argument");
  ASSERT_TRUE(lost_scalar);
  ASSERT_TRUE(
    downCast<BoundFunctionExpression>(*lost_scalar).GetChildren().size() == 1);
  RequireIssue(BoundExpressionSQLExporter::Export(*lost_scalar, context),
               LogicalPlanVerificationIssueCode::UNSUPPORTED_FUNCTION,
               root_path);
  auto lost_aggregate = bind_aggregate(
    "lost_sum_argument", "CAST(7 AS INTEGER), CAST(99 AS INTEGER)");
  ASSERT_TRUE(lost_aggregate);
  ASSERT_TRUE(
    downCast<BoundAggregateExpression>(*lost_aggregate).GetChildren().size() ==
    1);
  RequireIssue(BoundExpressionSQLExporter::Export(*lost_aggregate, context),
               LogicalPlanVerificationIssueCode::UNSUPPORTED_FUNCTION,
               root_path);
  auto standalone = SyntheticSum(Identifier("standalone_lost_argument"), 0);
  standalone.GetSignature().AddParameter(LogicalType::INTEGER);
  standalone.SetBindCallback(BindDropLastAggregateArgument);
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(Constant(Value::INTEGER(7)));
  arguments.push_back(Constant(Value::INTEGER(99)));
  auto standalone_bound =
    standalone.Bind(*connection.context, std::move(arguments));
  RequireFunctionIssue(
    BoundExpressionSQLExporter::Export(*standalone_bound, context),
    LogicalPlanVerificationIssueCode::UNSUPPORTED_FUNCTION, root_path,
    standalone.GetName(), {LogicalType::INTEGER, LogicalType::INTEGER},
    LogicalType::BIGINT);
  connection.Rollback();
}

TEST(SqlExportExpressionFunctionsTest,
     StandaloneBindingsRetainTheirCallbacksOnNameCollisions) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  ScalarFunction standalone_scalar(Identifier("abs"), {LogicalType::INTEGER},
                                   LogicalType::INTEGER,
                                   ScalarFunction::NopFunction);
  InvocationArguments scalar_children;
  scalar_children.push_back(Constant(Value::INTEGER(-7)));
  auto scalar =
    standalone_scalar.Bind(*connection.context, std::move(scalar_children));
  ASSERT_EQ(ExpressionExecutor::EvaluateScalar(*connection.context, *scalar),
            Value::INTEGER(-7));
  auto standalone_aggregate = SyntheticSum(Identifier("sum"), 1);
  InvocationArguments aggregate_children;
  aggregate_children.push_back(Constant(Value::INTEGER(7)));
  auto aggregate = standalone_aggregate.Bind(*connection.context,
                                             std::move(aggregate_children));
  ASSERT_EQ(aggregate->Function().GetName(), "sum");
  ASSERT_EQ(EvaluateAggregate(*aggregate), Value::BIGINT(8));
  test::CheckColumn(*connection.Query("SELECT abs(-7::INTEGER)"), 0, {7});
  test::CheckColumn(*connection.Query("SELECT sum(7::INTEGER)"), 0, {7});
  connection.Rollback();
}

TEST(SqlExportExpressionFunctionsTest, CanonicalizesNativeFunctionDefinitions) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  BoundExpressionSQLExportContext context;

  auto abs_definition = GetBuiltinScalarFunction(
    *connection.context, "abs", std::array{LogicalType{LogicalType::INTEGER}});
  FunctionBinder function_binder(*connection.context);
  auto bind_scalar_definition =
    [&](std::shared_ptr<const ScalarFunction> definition) {
      std::vector<std::unique_ptr<Expression>> children;
      children.push_back(Constant(Value::INTEGER(-7)));
      return function_binder.BindScalarFunction(std::move(definition),
                                                std::move(children));
    };
  std::vector<std::unique_ptr<Expression>> copied_children;
  copied_children.push_back(Constant(Value::INTEGER(-7)));
  auto copied_scalar =
    abs_definition->Bind(*connection.context, std::move(copied_children));
  RequireRoundTrip(connection, *copied_scalar, context, std::string(),
                   "abs(-7::INTEGER)");
  for (const bool clone : {false, true}) {
    auto definition = clone ? std::make_shared<ScalarFunction>(*abs_definition)
                            : abs_definition;
    auto bound = bind_scalar_definition(std::move(definition));
    auto exported = BoundExpressionSQLExporter::Export(*bound, context);
    ASSERT_TRUE(exported.IsSuccess());
    auto& call = downCast<FunctionExpression>(*exported.GetValue());
    EXPECT_TRUE(call.IsBuiltin());
    EXPECT_EQ(call.GetQualifiedName(), QualifiedName(Identifier("abs")));
    RequireRoundTrip(connection, *bound->Copy(), context, std::string(),
                     "abs(-7::INTEGER)");
  }
  ScalarFunctionSet scalar_set(Identifier("abs"));
  scalar_set.functions.push_back(abs_definition);
  scalar_set.ApplyToFunctions([](ScalarFunction&) {});
  ASSERT_TRUE(scalar_set.GetFunctionByOffset(0) != abs_definition);
  auto applied_scalar =
    bind_scalar_definition(scalar_set.GetFunctionByOffset(0));
  ASSERT_TRUE(downCast<BoundFunctionExpression>(*applied_scalar)
                .Function()
                .GetDefinition() == scalar_set.GetFunctionByOffset(0));
  ASSERT_TRUE(ExpressionExecutor::EvaluateScalar(
                *connection.context, *applied_scalar) == Value::INTEGER(7));
  RequireRoundTrip(connection, *applied_scalar, context, std::string(),
                   "abs(-7::INTEGER)");

  auto sum_definition = GetBuiltinAggregateFunction(
    *connection.context, "sum", std::array{LogicalType{LogicalType::INTEGER}});
  auto bind_aggregate_definition =
    [&](std::shared_ptr<const AggregateFunction> definition) {
      std::vector<std::unique_ptr<Expression>> children;
      children.push_back(Constant(Value::INTEGER(7)));
      return function_binder.BindAggregateFunction(std::move(definition),
                                                   std::move(children));
    };
  for (const bool clone : {false, true}) {
    auto definition = clone
                        ? std::make_shared<AggregateFunction>(*sum_definition)
                        : sum_definition;
    auto bound = bind_aggregate_definition(std::move(definition));
    RequireRoundTrip(connection, *bound->Copy(), context, std::string(),
                     "sum(7::INTEGER)");
  }
  InvocationArguments copied_aggregate_children;
  copied_aggregate_children.push_back(Constant(Value::INTEGER(7)));
  auto copied_aggregate = sum_definition->Bind(
    *connection.context, std::move(copied_aggregate_children));
  ASSERT_TRUE(EvaluateAggregate(*copied_aggregate) ==
              Value::HUGEINT(hugeint_t(7)));
  RequireRoundTrip(connection, *copied_aggregate, context, std::string(),
                   "sum(7::INTEGER)");

  AggregateFunctionSet aggregate_set(Identifier("sum"));
  aggregate_set.functions.push_back(sum_definition);
  aggregate_set.ApplyToFunctions([](AggregateFunction&) {});
  ASSERT_TRUE(aggregate_set.GetFunctionByOffset(0) != sum_definition);
  auto applied_aggregate =
    bind_aggregate_definition(aggregate_set.GetFunctionByOffset(0));
  ASSERT_TRUE(applied_aggregate->Function().GetDefinition() ==
              aggregate_set.GetFunctionByOffset(0));
  ASSERT_TRUE(EvaluateAggregate(*applied_aggregate) ==
              Value::HUGEINT(hugeint_t(7)));
  RequireRoundTrip(connection, *applied_aggregate, context, std::string(),
                   "sum(7::INTEGER)");
  connection.Rollback();
}

TEST(SqlExportExpressionFunctionsTest,
     PreservesQualifiedOperatorFunctionIdentity) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);

  auto plan = BindExportQuery(connection,
                              "SELECT pg_catalog.\"export_+\"(CAST(7 "
                              "AS INTEGER), CAST(2 AS INTEGER))");
  auto expression = FindExpression(*plan, [](const Expression& candidate) {
    return candidate.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
           downCast<BoundFunctionExpression>(candidate).Function().GetName() ==
             "export_+";
  });
  ASSERT_TRUE(expression);
  auto operator_expression = expression->Copy();
  auto& operator_function =
    downCast<BoundFunctionExpression>(*operator_expression);
  operator_function.IsOperatorMutable() = true;
  ASSERT_TRUE(ExpressionExecutor::EvaluateScalar(
                *connection.context, operator_function) == Value::INTEGER(5));

  BoundExpressionSQLExportContext context;
  auto result = BoundExpressionSQLExporter::Export(operator_function, context);
  ASSERT_TRUE(result.IsSuccess());
  auto& parsed = downCast<FunctionExpression>(*result.GetValue());
  auto& definition = operator_function.Function().GetDefinition();
  ASSERT_TRUE(definition);
  ASSERT_FALSE(parsed.IsOperator());
  ASSERT_TRUE(parsed.IsBuiltin());
  ASSERT_EQ(parsed.FunctionName(), definition->GetName());

  auto rebound = connection.Query("SELECT " + parsed.ToString());
  ASSERT_FALSE(rebound->HasError());
  ASSERT_TRUE(rebound->GetTypes() ==
              std::vector<LogicalType>{LogicalType::INTEGER});
  ASSERT_TRUE(rebound->Collection().GetValue(0, 0) == Value::INTEGER(5));
  connection.Rollback();
}

TEST(SqlExportExpressionFunctionsTest,
     OwnsNamedArgumentsAfterSourceDestruction) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  const std::string query =
    "SELECT struct_insert({'a': 1}, \"named field\" := 2)";
  auto plan = BindExportQuery(connection, query);
  auto expression = FindExpression(*plan, [](const Expression& candidate) {
    return candidate.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
           downCast<BoundFunctionExpression>(candidate).Function().GetName() ==
             "struct_insert";
  });
  ASSERT_TRUE(expression);
  auto expected = connection.Query(query);
  expected->ThrowIfError();
  BoundExpressionSQLExportContext context;

  auto exported = BoundExpressionSQLExporter::Export(*expression, context);
  ASSERT_TRUE(exported.IsSuccess());
  auto retained_ast = exported.GetValue()->Copy();
  exported.GetValue().reset();
  plan.reset();
  expression = nullptr;
  auto retained = connection.Query("SELECT " + retained_ast->ToString());
  retained->ThrowIfError();
  ASSERT_TRUE(retained->GetTypes() == expected->GetTypes());
  test::CheckRows(*retained, *expected);
  connection.Rollback();
}

TEST(SqlExportExpressionFunctionsTest, UsesScalarUnbindCallbacks) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto bind_definition = [&](const Identifier& name,
                             const std::vector<LogicalType>& types,
                             scalar_function_unbind_t callback) {
    auto definition =
      std::make_shared<ScalarFunction>(*GetBuiltinScalarFunction(
        *connection.context, name.GetIdentifierName(), types));
    definition->SetUnbindCallback(callback);
    std::vector<std::unique_ptr<Expression>> children;
    for (auto& type : types) {
      children.push_back(Constant(
        type == LogicalType::INTEGER ? Value::INTEGER(-7) : Value::DOUBLE(2)));
    }
    FunctionBinder binder(*connection.context);
    return binder.BindScalarFunction(std::move(definition),
                                     std::move(children));
  };

  auto positional = bind_definition(Identifier("abs"), {LogicalType::INTEGER},
                                    PositionalSQLUnbind);
  auto positional_result = BoundExpressionSQLExporter::Export(*positional, {});
  ASSERT_TRUE(positional_result.IsSuccess());
  auto& positional_call =
    downCast<FunctionExpression>(*positional_result.GetValue());
  ASSERT_TRUE(positional_call.GetArguments().size() == 1);
  ASSERT_FALSE(positional_call.GetArguments()[0].HasName());
  connection.Query("SELECT " + positional_call.ToString())->ThrowIfError();

  auto missing = bind_definition(Identifier("abs"), {LogicalType::INTEGER},
                                 DeclineSQLUnbind);
  auto missing_result = BoundExpressionSQLExporter::Export(*missing, {});
  ASSERT_TRUE(missing_result.HasError());
  ASSERT_TRUE(missing_result.GetIssues()[0].code ==
              LogicalPlanVerificationIssueCode::UNSUPPORTED_FUNCTION);

  connection.Rollback();
}

TEST(SqlExportExpressionFunctionsTest,
     RetainsBoundAliasNamesAcrossCopiesAndRenamedInputs) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  connection.Query("CREATE TEMP TABLE names(\"MiXeD' name\" INTEGER)")
    ->ThrowIfError();
  connection.Query("INSERT INTO names VALUES (1),(NULL),(1)")->ThrowIfError();
  auto plan =
    BindExportQuery(connection, "SELECT alias(\"MiXeD' name\") FROM names");
  auto expression = FindExpression(*plan, [](const Expression& candidate) {
    return candidate.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
           downCast<BoundFunctionExpression>(candidate).Function().GetName() ==
             "alias";
  });
  ASSERT_TRUE(expression);
  auto renamed = expression->Copy();
  downCast<BoundFunctionExpression>(*renamed).GetChildren()[0]->SetAlias(
    Identifier("discarded display name"));
  for (bool binary : {false, true}) {
    auto copy =
      binary ? BinaryRoundTrip(*connection.context, *renamed) : renamed->Copy();
    auto& function = downCast<BoundFunctionExpression>(*copy);
    auto binding =
      downCast<BoundColumnRefExpression>(*function.GetChildren()[0]).Binding();
    auto context =
      ResolveBinding(binding, {Identifier("renamed")}, LogicalType::INTEGER);
    const std::string from =
      " FROM (SELECT \"MiXeD' name\" AS renamed FROM names)";
    RequireRoundTrip(connection, function, context, from, "'MiXeD'' name'");
    function.SetAlias(Identifier("explicit"));
    RequireRoundTrip(connection, function, context, from, "'explicit'");
  }
  connection.Rollback();
}

TEST(SqlExportExpressionFunctionsTest,
     FunctionDeserializationRestoresEnclosingContextAfterCallbackExceptions) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto plan =
    BindExportQuery(connection, "SELECT throwing_deserializer(7::INTEGER)");
  auto expression = FindExpression(*plan, [](const Expression& candidate) {
    return candidate.GetExpressionType() == ExpressionType::BOUND_FUNCTION;
  });
  ASSERT_TRUE(expression);
  MemoryStream stream(Allocator::Get(*connection.context));
  BinarySerializer::Serialize(*expression, stream);
  stream.Rewind();
  BinaryDeserializer deserializer(stream);
  deserializer.Set<ClientContext&>(*connection.context);
  const LogicalType enclosing_type = LogicalType::VARCHAR;
  InvocationArguments enclosing_children;
  enclosing_children.push_back(Constant(Value::BIGINT(42)));
  deserializer.Set<const LogicalType&>(enclosing_type);
  deserializer.Set<const InvocationArguments&>(enclosing_children);
  ASSERT_THROW(deserializer.Deserialize<Expression>(), InvalidInputException);
  ASSERT_TRUE(&deserializer.Get<const LogicalType&>() == &enclosing_type);
  ASSERT_TRUE(&deserializer.Get<const InvocationArguments&>() ==
              &enclosing_children);
  connection.Rollback();
}

}  // namespace duckdb::expression_test
