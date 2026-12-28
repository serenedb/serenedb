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

#include "server/planner/subquery/has_volatile_expressions.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

bool HasVolatileExpressionsIgnoringError(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_FUNCTION: {
      auto& function = downCast<BoundFunctionExpression>(expr).Function();
      if (function.HasBindLambdaCallback() ||
          (function.GetStability() == FunctionStability::VOLATILE &&
           !ErrorFun::IsError(function))) {
        return expr.IsVolatile();
      }
      break;
    }
    case ExpressionClass::BOUND_CASE:
    case ExpressionClass::BOUND_CONJUNCTION:
    case ExpressionClass::BOUND_OPERATOR:
      break;
    default:
      return expr.IsVolatile();
  }
  bool is_volatile = false;
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    is_volatile = is_volatile || HasVolatileExpressionsIgnoringError(child);
  });
  return is_volatile;
}

bool HasVolatileExpressionsIgnoringError(const LogicalOperator& op) {
  bool is_volatile = false;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expression) {
      if (HasVolatileExpressionsIgnoringError(**expression)) {
        is_volatile = true;
      }
    });
  if (is_volatile) {
    return true;
  }
  for (auto& child : op.children) {
    if (child && HasVolatileExpressionsIgnoringError(*child)) {
      return true;
    }
  }
  return false;
}

}  // namespace duckdb
