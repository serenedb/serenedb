////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"

namespace duckdb {
namespace {

bool IsNullWithoutRow(ClientContext& context, const Expression& value) {
  auto without_row = value.Copy();
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    without_row,
    [](BoundColumnRefExpression& column, std::unique_ptr<Expression>& expr) {
      expr = std::make_unique<BoundConstantExpression>(
        Value{column.GetReturnType()});
    });
  Value result;
  return without_row->IsFoldable() &&
         ExpressionExecutor::TryEvaluateFoldable(context, *without_row,
                                                 result) &&
         result.IsNull();
}

std::unique_ptr<FunctionData> BindTypeOfValue(BindScalarFunctionInput& input) {
  input.GetBoundFunction().SetReturnType(
    input.GetArguments()[0]->GetReturnType());
  return nullptr;
}

std::unique_ptr<Expression> BindOfRow(FunctionBindExpressionInput& input) {
  auto& value = input.children[0];
  if (IsNullWithoutRow(input.context, *value)) {
    return std::move(value);
  }
  auto is_there = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
  is_there->GetChildrenMutable().push_back(std::move(input.children[1]));
  auto missing =
    std::make_unique<BoundConstantExpression>(Value{value->GetReturnType()});
  return std::make_unique<BoundCaseExpression>(
    std::move(is_there), std::move(value), std::move(missing));
}

}  // namespace

ScalarFunction OfRowFun::GetFunction() {
  ScalarFunction function{{}, LogicalType::ANY, nullptr, BindTypeOfValue};
  function.GetSignature()
    .AddParameter("value", LogicalType::ANY)
    .AddParameter("row", LogicalType::ANY);
  function.SetBindExpressionCallback(BindOfRow);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

}  // namespace duckdb
