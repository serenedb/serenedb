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

#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {
namespace {

Value CanCastImplicitly(const LogicalType& source, const LogicalType& target) {
  return Value::BOOLEAN(
    CastFunctionSet::Get().ImplicitCastCost(source, target) >= 0);
}

void CanCastImplicitlyFunction(DataChunk& args, ExpressionState&,
                               Vector& result) {
  result.Reference(
    CanCastImplicitly(args.data[0].GetType(), args.data[1].GetType()),
    count_t(args.size()));
}

std::unique_ptr<Expression> BindCanCastImplicitlyExpression(
  FunctionBindExpressionInput& input) {
  auto& source_type = input.children[0]->GetReturnType();
  auto& target_type = input.children[1]->GetReturnType();
  if (source_type.id() == LogicalTypeId::UNKNOWN ||
      source_type.id() == LogicalTypeId::SQLNULL ||
      target_type.id() == LogicalTypeId::UNKNOWN ||
      target_type.id() == LogicalTypeId::SQLNULL) {
    // parameter - unknown return type
    return nullptr;
  }
  // emit a constant expression
  return std::make_unique<BoundConstantExpression>(
    CanCastImplicitly(source_type, target_type));
}

}  // namespace

ScalarFunction CanCastImplicitlyFun::GetFunction() {
  auto fun =
    ScalarFunction({}, LogicalType::BOOLEAN, CanCastImplicitlyFunction);
  fun.GetSignature()
    .AddParameter("source_type", LogicalType::ANY)
    .AddParameter("target_type", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetBindExpressionCallback(BindCanCastImplicitlyExpression);
  return fun;
}

}  // namespace duckdb
