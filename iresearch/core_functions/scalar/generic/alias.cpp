////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct AliasBindData final : public FunctionData {
  explicit AliasBindData(Identifier alias_p) : alias(std::move(alias_p)) {}

  Identifier alias;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<AliasBindData>(alias);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<AliasBindData>(other_p);
    return alias == other.alias;
  }
};

std::unique_ptr<FunctionData> AliasBind(BindScalarFunctionInput& input) {
  return std::make_unique<AliasBindData>(input.GetArguments()[0]->GetName());
}

void AliasSerialize(Serializer& serializer,
                    const optional_ptr<FunctionData> data,
                    const BoundScalarFunction&) {
  serializer.WriteProperty(100, "alias", downCast<AliasBindData>(*data).alias);
}

std::unique_ptr<FunctionData> AliasDeserialize(Deserializer& deserializer,
                                               BoundScalarFunction&) {
  return std::make_unique<AliasBindData>(
    deserializer.ReadProperty<Identifier>(100, "alias"));
}
std::unique_ptr<ParsedExpression> AliasUnbind(FunctionUnbindInput& input) {
  auto& expression = input.expression;
  if (input.children.size() != 1 ||
      (expression.GetAlias().empty() && !expression.BindInfo())) {
    return nullptr;
  }
  auto value = Value(expression.GetAlias().empty()
                       ? downCast<AliasBindData>(*expression.BindInfo()).alias
                       : expression.GetAlias());
  auto call = FunctionExpression::Builtin(
    expression.Function().GetDefinition()->name, std::move(input.children));
  auto result = std::make_unique<CaseExpression>();
  result->CaseChecksMutable().push_back(
    {std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL,
                                          std::move(call)),
     ConstantExpression::FromValue(value)});
  result->ElseMutable() = ConstantExpression::FromValue(value);
  return std::move(result);
}

}  // namespace

static void AliasFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& bind_data = downCast<AliasBindData>(*func_expr.BindInfo());
  Value v(state.expr.GetAlias().empty() ? bind_data.alias
                                        : state.expr.GetAlias());
  result.Reference(v, count_t(args.size()));
}

ScalarFunction AliasFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::VARCHAR, AliasFunction, AliasBind);
  fun.GetSignature().AddParameter("expr", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.GetProperties().SetRequiresExpressionNames(true);
  fun.SetSerializeCallback(AliasSerialize);
  fun.SetDeserializeCallback(AliasDeserialize);
  fun.SetUnbindCallback(AliasUnbind);
  return fun;
}

}  // namespace duckdb
