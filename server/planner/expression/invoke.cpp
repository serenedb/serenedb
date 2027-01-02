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

#include "server/planner/expression/invoke.hpp"

#include <ranges>
#include <utility>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {
namespace {

constexpr idx_t kParameter = DConstants::INVALID_INDEX;

void Capture(std::unique_ptr<Expression>& expr,
             std::vector<std::unique_ptr<Expression>>& captures) {
  switch (expr->GetExpressionClass()) {
    case ExpressionClass::BOUND_LAMBDA:
      return;
    case ExpressionClass::BOUND_REF:
      if (auto& index =
            downCast<BoundReferenceExpression>(*expr).IndexMutable();
          index == kParameter) {
        index = 0;
        return;
      }
      [[fallthrough]];
    case ExpressionClass::BOUND_COLUMN_REF:
    case ExpressionClass::BOUND_LAMBDA_REF:
    case ExpressionClass::BOUND_PARAMETER:
    case ExpressionClass::BOUND_SUBQUERY: {
      auto reference = std::make_unique<BoundReferenceExpression>(
        expr->GetAlias(), expr->GetReturnType(), captures.size() + 1);
      captures.push_back(std::exchange(expr, std::move(reference)));
      return;
    }
    default:
      ExpressionIterator::EnumerateChildren(
        *expr,
        [&](std::unique_ptr<Expression>& child) { Capture(child, captures); });
  }
}

}  // namespace

std::unique_ptr<Expression> BindInvoke(
  ClientContext& context, std::shared_ptr<Expression> body,
  std::vector<Identifier> names,
  std::vector<std::unique_ptr<Expression>> parameters,
  std::vector<std::unique_ptr<Expression>> captures) {
  auto lambda = std::make_unique<BoundLambdaExpression>(
    ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(body),
    parameters.size());
  lambda->SetParameterNames(std::move(names));
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.reserve(parameters.size() + 1);
  arguments.push_back(std::move(lambda));
  arguments.append_range(std::views::as_rvalue(parameters));
  auto result =
    BindBuiltinScalarFunction(context, InvokeFun::Name, std::move(arguments));
  result->GetChildrenMutable().append_range(std::views::as_rvalue(captures));
  return result;
}

std::unique_ptr<Expression> ComputeOnce(
  ClientContext& context, std::unique_ptr<Expression> value,
  absl::FunctionRef<std::unique_ptr<Expression>(const Expression& value)>
    make_body) {
  if (!value->IsVolatile() && !value->HasSubquery()) {
    return make_body(*value);
  }
  const BoundReferenceExpression parameter{Identifier{"value"},
                                           value->GetReturnType(), kParameter};
  auto body = make_body(parameter);
  std::vector<std::unique_ptr<Expression>> captures;
  Capture(body, captures);
  std::vector<std::unique_ptr<Expression>> parameters;
  parameters.push_back(std::move(value));
  return BindInvoke(context, std::move(body), {parameter.GetAlias()},
                    std::move(parameters), std::move(captures));
}

}  // namespace duckdb
