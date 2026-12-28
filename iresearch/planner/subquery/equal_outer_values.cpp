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

#include "iresearch/planner/subquery/equal_outer_values.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <string_view>

#include "iresearch/common/type_visitor.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/utils/down_cast.hpp"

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

bool IsNonZero(const Expression& expr) {
  if (BoundCastExpression::IsCast(expr)) {
    const auto& value =
      BoundCastExpression::Child(downCast<BoundFunctionExpression>(expr));
    return expr.GetReturnType().IsFloating() &&
           !value.GetReturnType().IsFloating() && IsNonZero(value);
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return false;
  }
  const auto& value = downCast<BoundConstantExpression>(expr).GetValue();
  return !value.IsNull() && value.GetValue<double>() != 0;
}

enum class Results : uint8_t {
  Same,
  Equal,
  Different,
};

Results ResultsForEqualNumbers(const Expression& expr) {
  const auto is_number = [](const Expression& value) {
    return value.GetReturnType().IsNumeric();
  };
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
      !is_number(expr) || !ExpressionIterator::AllChild(expr, is_number)) {
    return Results::Different;
  }
  const auto name =
    downCast<BoundFunctionExpression>(expr).Function().GetPrimaryName();
  const bool adds = name == "+" || name == "-";
  if (!adds && name != "*" && !BoundCastExpression::IsCast(expr)) {
    return Results::Different;
  }
  return !expr.GetReturnType().IsFloating() ||
             (adds && ExpressionIterator::AnyChild(expr, IsNonZero))
           ? Results::Same
           : Results::Equal;
}

Results ResultsForEqualValues(const Expression& expr, IsOuterColumn is_outer) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    return is_outer(downCast<BoundColumnRefExpression>(expr).Binding())
             ? Results::Equal
             : Results::Same;
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
    const auto& plan = downCast<BoundSubqueryExpression>(expr).Subquery().plan;
    if (!plan || TellsApart(*plan, is_outer)) {
      return Results::Different;
    }
  }
  auto results = Results::Same;
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    results = std::max(results, ResultsForEqualValues(child, is_outer));
  });
  if (results != Results::Equal) {
    return results;
  }
  return ComparesValues(expr) ? Results::Same : ResultsForEqualNumbers(expr);
}

bool TellsApart(const LogicalOperator& op, IsOuterColumn is_outer) {
  const auto unnoticed =
    op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
        op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN
      ? Results::Equal
      : Results::Same;
  bool tells_apart = false;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expression) {
      tells_apart = tells_apart ||
                    ResultsForEqualValues(**expression, is_outer) > unnoticed;
    });
  return tells_apart || absl::c_any_of(op.children, [&](const auto& child) {
           return child && TellsApart(*child, is_outer);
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

bool TellsEqualValuesApart(IsOuterColumn is_outer, const LogicalOperator& plan,
                           optional_ptr<const Expression> condition) {
  return TellsApart(plan, is_outer) ||
         (condition &&
          ResultsForEqualValues(*condition, is_outer) != Results::Same);
}

}  // namespace duckdb
