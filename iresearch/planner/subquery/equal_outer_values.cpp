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

#include <string_view>

#include "iresearch/common/type_visitor.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"

namespace duckdb {
namespace {

bool TellsApart(const LogicalOperator& op, const column_binding_set_t& columns);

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
  const std::string_view name = expr.Cast<BoundFunctionExpression>()
                                  .Function()
                                  .GetName()
                                  .GetIdentifierName();
  return name == "normalized_interval" || name == "variant_comparator";
}

bool IsColumn(const Expression& expr, const column_binding_set_t& columns) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
         columns.contains(expr.Cast<BoundColumnRefExpression>().Binding());
}

bool TellsApart(const Expression& expr, const column_binding_set_t& columns) {
  if (IsColumn(expr, columns)) {
    return true;
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
    const auto& plan = expr.Cast<BoundSubqueryExpression>().Subquery().plan;
    if (!plan || TellsApart(*plan, columns)) {
      return true;
    }
  }
  const bool compares = ComparesValues(expr);
  return ExpressionIterator::AnyChild(expr, [&](const Expression& child) {
    return !(compares && IsColumn(child, columns)) &&
           TellsApart(child, columns);
  });
}

bool TellsApart(const LogicalOperator& op,
                const column_binding_set_t& columns) {
  const bool compares =
    op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
    op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN;
  bool tells_apart = false;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expression) {
      tells_apart =
        tells_apart || (!(compares && IsColumn(**expression, columns)) &&
                        TellsApart(**expression, columns));
    });
  return tells_apart || absl::c_any_of(op.children, [&](const auto& child) {
           return child && TellsApart(*child, columns);
         });
}

}  // namespace

bool HasSeveralRepresentations(const LogicalType& type) {
  return TypeVisitor::Contains(type, [](const LogicalType& child) {
    return child.id() == LogicalTypeId::INTERVAL ||
           child.id() == LogicalTypeId::VARIANT;
  });
}

bool TellsEqualValuesApart(const CorrelatedColumns& columns,
                           const LogicalOperator& plan,
                           optional_ptr<const Expression> condition) {
  column_binding_set_t bindings;
  for (const auto& column : columns) {
    if (HasSeveralRepresentations(column.type)) {
      bindings.insert(column.binding);
    }
  }
  return !bindings.empty() &&
         (TellsApart(plan, bindings) ||
          (condition && TellsApart(*condition, bindings)));
}

}  // namespace duckdb
