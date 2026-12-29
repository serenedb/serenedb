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

#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {

using irs::utils::downCast;

namespace {
namespace {

static std::vector<std::string> GetCollations(const LogicalType& type) {
  std::vector<std::string> result;
  TypeVisitor::Contains(type, [&](const LogicalType& child) {
    if (child.id() == LogicalTypeId::VARCHAR) {
      result.emplace_back(StringType::GetCollation(child));
    }
    return false;
  });
  return result;
}

static void RequireExpressionType(const Expression& original,
                                  const Expression& copy) {
  ASSERT_TRUE(original.GetReturnType() == copy.GetReturnType());
  ASSERT_TRUE(GetCollations(original.GetReturnType()) ==
              GetCollations(copy.GetReturnType()));
  ASSERT_TRUE(original.GetAlias() == copy.GetAlias());
}

static std::unique_ptr<Expression> CopyExpression(
  ClientContext& context, const Expression& expression) {
  MemoryStream stream(Allocator::Get(context));
  BinarySerializer::Serialize(expression, stream);
  stream.Rewind();
  BinaryDeserializer deserializer{stream};
  deserializer.Set<ClientContext&>(context);
  return deserializer.Deserialize<Expression>();
}

static void CheckExpressionTypes(ClientContext& context,
                                 const Expression& expression) {
  SCOPED_TRACE(::testing::Message{} << "expression " << expression.ToString());
  RequireExpressionType(expression, *expression.Copy());
  if (expression.GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
    RequireExpressionType(expression, *CopyExpression(context, expression));
  }
  ExpressionIterator::EnumerateChildren(
    expression,
    [&](const Expression& child) { CheckExpressionTypes(context, child); });
}

static void CheckPlanExpressionTypes(ClientContext& context,
                                     const LogicalOperator& plan) {
  for (auto& expression : plan.expressions) {
    CheckExpressionTypes(context, *expression);
  }
  for (auto& child : plan.children) {
    CheckPlanExpressionTypes(context, *child);
  }
}

struct ReplacementBindData : FunctionData {
  explicit ReplacementBindData(bool replace_p) : replace(replace_p) {}
  bool replace;
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<ReplacementBindData>(replace);
  }
  bool Equals(const FunctionData& other) const final {
    return replace == downCast<ReplacementBindData>(other).replace;
  }
};

}  // namespace

TEST(ExpressionTypeSerializationTest,
     ExpressionCopiesPreserveCollationsThroughBinarySerialization) {
  Connection connection;
  connection.Query("CREATE TEMP TABLE values_to_copy(v VARCHAR)")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  for (const auto& expression :
       {"'A' COLLATE nocase", "NULL::VARCHAR COLLATE nocase",
        "concat(v,'') COLLATE nocase", "concat(v,'') COLLATE \"binary\"",
        "v COLLATE nocase.noaccent", "[[v COLLATE nocase]]",
        "[v COLLATE nocase,NULL]::VARCHAR[2]", "{'s': v COLLATE nocase}",
        "map([v COLLATE nocase], [v])", "union_value(s := v COLLATE nocase)",
        "min(v COLLATE nocase)", "first_value(v COLLATE nocase) OVER ()"}) {
    SCOPED_TRACE(expression);
    Parser parser(*connection.context);
    parser.ParseQuery(std::string("SELECT ") + expression +
                      " AS result FROM values_to_copy");
    Planner planner(*connection.context);
    planner.CreatePlan(std::move(parser.statements[0]));
    CheckPlanExpressionTypes(*connection.context, *planner.plan);
  }
  connection.Rollback();
}

void RegisterCopyString(BuiltinFunctions& loader) {
  ScalarFunction function("copy_string", {LogicalType::VARCHAR},
                          LogicalType::VARCHAR, ScalarFunction::NopFunction);
  function.SetBindCallback(
    [](BindScalarFunctionInput&) -> std::unique_ptr<FunctionData> {
      return std::make_unique<ReplacementBindData>(false);
    });
  function.SetSerializeCallback([](Serializer&,
                                   const optional_ptr<FunctionData>,
                                   const BoundScalarFunction&) {});
  function.SetDeserializeCallback(
    [](Deserializer&, BoundScalarFunction&) -> std::unique_ptr<FunctionData> {
      return std::make_unique<ReplacementBindData>(true);
    });
  function.SetBindExpressionCallback(
    [](FunctionBindExpressionInput& input) -> std::unique_ptr<Expression> {
      if (!downCast<ReplacementBindData>(*input.bind_data).replace) {
        return nullptr;
      }
      if (downCast<BoundConstantExpression>(*input.children[0]).GetValue() ==
          Value("42")) {
        return std::make_unique<BoundConstantExpression>(Value::INTEGER(42));
      }
      return input.children[0]->Copy();
    });
  loader.AddFunction(std::move(function));
}
SDB_TEST_FUNCTIONS kCopyString{"CopyString", &RegisterCopyString};

TEST(ExpressionTypeSerializationTest,
     DeserializedBindExpressionReplacementsRetainResultAnnotations) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  Parser parser(*connection.context);
  parser.ParseQuery("SELECT copy_string('A') COLLATE nocase AS annotated");
  Planner planner(*connection.context);
  planner.CreatePlan(std::move(parser.statements[0]));
  auto& expression = *planner.plan->expressions[0];
  ASSERT_TRUE(expression.GetExpressionClass() ==
              ExpressionClass::BOUND_FUNCTION);
  CheckExpressionTypes(*connection.context, expression);
  auto copy = CopyExpression(*connection.context, expression);
  ASSERT_TRUE(copy->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT);
  ASSERT_TRUE(downCast<BoundConstantExpression>(*copy).GetValue() ==
              Value("A"));
  parser.statements.clear();
  parser.ParseQuery("SELECT copy_string('42') COLLATE nocase AS annotated");
  Planner cast_planner(*connection.context);
  cast_planner.CreatePlan(std::move(parser.statements[0]));
  auto& cast_expression = *cast_planner.plan->expressions[0];
  CheckExpressionTypes(*connection.context, cast_expression);
  auto cast_copy = CopyExpression(*connection.context, cast_expression);
  ASSERT_TRUE(cast_copy->GetExpressionType() == ExpressionType::OPERATOR_CAST);

  connection.Rollback();
}

TEST(ExpressionTypeSerializationTest,
     ExpressionRewritesPreserveCompatibleResultAnnotations) {
  Connection connection;
  connection
    .Query(
      "CREATE TEMP TABLE rewrite_values(v VARCHAR); INSERT INTO rewrite_values "
      "VALUES ('A'),('a'),(NULL)")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  for (const auto& expression :
       {"(v || '') COLLATE nocase", "('' || v) COLLATE nocase",
        "replace(v,'x','x') COLLATE nocase",
        "CASE WHEN true THEN v ELSE NULL END COLLATE nocase",
        "CASE WHEN false THEN NULL ELSE v END COLLATE nocase",
        "coalesce(v,NULL) COLLATE nocase", "least(v,v) COLLATE nocase",
        "greatest(v,v) COLLATE nocase", "('A' || '') COLLATE nocase",
        "CASE WHEN true THEN [[v]] ELSE [['A' COLLATE nocase]] END",
        "CAST(12.5 AS DECIMAL(9,2))+CAST(0 AS DECIMAL(9,2))"}) {
    SCOPED_TRACE(expression);
    Parser parser(*connection.context);
    parser.ParseQuery(std::string("SELECT ") + expression +
                      " AS result FROM rewrite_values");
    Planner planner(*connection.context);
    planner.CreatePlan(std::move(parser.statements[0]));
    planner.plan->ResolveOperatorTypes();
    auto type = planner.plan->types[0];
    Optimizer optimizer(*planner.binder, *connection.context);
    auto plan = optimizer.Optimize(std::move(planner.plan));
    plan->ResolveOperatorTypes();
    ASSERT_TRUE(plan->types[0] == type);
    ASSERT_TRUE(GetCollations(plan->types[0]) == GetCollations(type));
    std::function<void(LogicalOperator&)> check_rewrites =
      [&](LogicalOperator& op) {
        LogicalOperatorVisitor::EnumerateExpressions(
          op, [&](std::unique_ptr<Expression>* expr) {
            ExpressionIterator::VisitExpression<BoundFunctionExpression>(
              **expr, [&](const BoundFunctionExpression& function) {
                ASSERT_TRUE(function.Function().GetName() != "||");
                ASSERT_TRUE(function.Function().GetName() != "replace");
              });
          });
        for (auto& child : op.children) {
          check_rewrites(*child);
        }
      };
    check_rewrites(*plan);
  }
  connection.Rollback();
}

TEST(ExpressionTypeSerializationTest, ConstantMutationsSynchronizeResultTypes) {
  BoundConstantExpression expression(Value("A"));
  Expression& base = expression;
  auto type = LogicalType::VARCHAR_COLLATION("nocase");
  base.SetReturnType(type);
  ASSERT_TRUE(expression.GetReturnType().EqualsIncludingCollation(type));
  ASSERT_TRUE(expression.GetValue().type().EqualsIncludingCollation(type));
  expression.SetValue(Value::BIGINT(42));
  ASSERT_TRUE(expression.GetReturnType() == LogicalType::BIGINT);
  ASSERT_TRUE(expression.GetValue() == Value::BIGINT(42));
  auto value = expression.TakeValue();
  ASSERT_TRUE(value == Value::BIGINT(42));
  expression.SetValue(Value(type));
  ASSERT_TRUE(expression.GetValue().IsNull());
  ASSERT_TRUE(expression.GetReturnType().EqualsIncludingCollation(type));
}

}  // namespace
}  // namespace duckdb
