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

#include "server/planner/subquery/equal_outer_values.hpp"

#include <absl/algorithm/container.h>

#include <string_view>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {
namespace {

bool TellsApart(const LogicalOperator& op, IsOuterColumn is_outer);

bool ComparesValues(const Expression& expr) {
  const auto type = expr.GetExpressionType();
  if (type == ExpressionType::OPERATOR_IS_NULL ||
      type == ExpressionType::OPERATOR_IS_NOT_NULL ||
      type == ExpressionType::COMPARE_BETWEEN ||
      BoundComparisonExpression::IsComparison(expr)) {
    return true;
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  const auto name =
    downCast<BoundFunctionExpression>(expr).Function().GetPrimaryName();
  return name == "normalized_interval" || name == "variant_comparator";
}

bool IsColumn(const Expression& expr, IsOuterColumn is_outer) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
         is_outer(downCast<BoundColumnRefExpression>(expr).Binding());
}

bool TellsApart(const Expression& expr, IsOuterColumn is_outer) {
  if (IsColumn(expr, is_outer)) {
    return true;
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
    const auto& plan = downCast<BoundSubqueryExpression>(expr).Subquery().plan;
    if (!plan || TellsApart(*plan, is_outer)) {
      return true;
    }
  }
  const bool compares = ComparesValues(expr);
  return ExpressionIterator::AnyChild(expr, [&](const Expression& child) {
    return !(compares && IsColumn(child, is_outer)) &&
           TellsApart(child, is_outer);
  });
}

bool TellsApart(const LogicalOperator& plan, IsOuterColumn is_outer) {
  return LogicalOperatorVisitor::AnyOperator(
    plan, [&](const LogicalOperator& op) {
      const bool compares =
        op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
        op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN;
      return LogicalOperatorVisitor::AnyExpression(
        op, [&](const Expression& expression) {
          return !(compares && IsColumn(expression, is_outer)) &&
                 TellsApart(expression, is_outer);
        });
    });
}

}  // namespace

bool HasSeveralRepresentations(const LogicalType& type) {
  return TypeVisitor::Contains(type, [](const LogicalType& child) {
    return child.id() == LogicalTypeId::INTERVAL ||
           child.id() == LogicalTypeId::VARIANT;
  });
}

bool EqualColumnsCanDiffer(const LogicalType& type) {
  return HasSeveralRepresentations(type) ||
         TypeVisitor::Contains(
           type, [](const LogicalType& child) { return child.IsFloating(); });
}

void AppendRepresentationKeys(ClientContext& context,
                              LogicalProjection& projection,
                              const LogicalType& type, ColumnBinding source) {
  const auto call = [&](std::string_view function,
                        std::unique_ptr<Expression> value) {
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(std::move(value));
    projection.expressions.push_back(
      BindBuiltinScalarFunction(context, function, std::move(arguments)));
  };
  auto value = std::make_unique<BoundColumnRefExpression>(type, source);
  if (type.id() == LogicalTypeId::INTERVAL) {
    call(IntervalPartsFun::Name, std::move(value));
    return;
  }
  if (type.id() == LogicalTypeId::VARIANT) {
    call("variant_typeof", value->Copy());
  }
  projection.expressions.push_back(BoundCastExpression::AddCastToType(
    context, std::move(value), LogicalType::VARCHAR));
}

bool TellsEqualValuesApart(IsOuterColumn is_outer,
                           optional_ptr<const LogicalOperator> plan,
                           optional_ptr<const Expression> condition) {
  return (plan && TellsApart(*plan, is_outer)) ||
         (condition && TellsApart(*condition, is_outer));
}

}  // namespace duckdb
