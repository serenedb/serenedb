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
#include <array>
#include <optional>
#include <string_view>

#include "iresearch/common/type_visitor.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_unnest.hpp"
#include "iresearch/planner/operator/logical_window.hpp"

namespace duckdb {

namespace {

enum class Results : uint8_t {
  IDENTICAL,
  EQUAL,
  DIFFERENT,
};

bool IsDivision(std::string_view name) { return name == "/" || name == "//"; }

bool KeepsEquality(std::string_view name) {
  static constexpr std::array FUNCTIONS = std::to_array<std::string_view>(
    {"%",        "*",     "+",       "-",     "abs",   "acos", "acosh",
     "asin",     "asinh", "atan",    "atanh", "cbrt",  "ceil", "ceiling",
     "cos",      "cosh",  "degrees", "exp",   "floor", "fmod", "greatest",
     "isfinite", "isinf", "isnan",   "least", "ln",    "log",  "log10",
     "log2",     "mod",   "radians", "round", "row",   "sign", "sin",
     "sinh",     "sqrt",  "tan",     "tanh",  "trunc"});
  return IsDivision(name) || name.starts_with("struct_extract") ||
         absl::c_linear_search(FUNCTIONS, name);
}

bool IsPower(std::string_view name) {
  return name == "^" || name == "**" || name == "pow" || name == "power";
}

bool IsPositiveConstant(const Expression& expr) {
  if (BoundCastExpression::IsCast(expr)) {
    return ExpressionIterator::AllChild(expr, IsPositiveConstant);
  }
  if (expr.GetExpressionType() != ExpressionType::VALUE_CONSTANT ||
      !expr.GetReturnType().IsNumeric()) {
    return false;
  }
  auto& value = expr.Cast<BoundConstantExpression>().GetValue();
  return !value.IsNull() && value.GetValue<double>() > 0;
}

bool ShowsRepresentation(const LogicalType& type) {
  return TypeVisitor::Contains(type, [](const LogicalType& child) {
    return child.id() == LogicalTypeId::INTERVAL ||
           child.id() == LogicalTypeId::VARIANT;
  });
}

bool HoldsFloats(const LogicalType& type) {
  return !BoundComparisonExpression::EqualityPreservesValueRepresentation(
           type) &&
         !ShowsRepresentation(type);
}

class EqualOuterValues {
 public:
  EqualOuterValues(ClientContext& context, const CorrelatedColumns& correlated)
    : zero_divisor_fails(!Settings::Get<IeeeFloatingPointOpsSetting>(context)) {
    for (auto& column : correlated) {
      if (!BoundComparisonExpression::EqualityPreservesValueRepresentation(
            column.type)) {
        columns.insert(column.binding);
      }
    }
  }

  bool TellsApart(const LogicalOperator& plan,
                  optional_ptr<const Expression> condition) {
    if (columns.empty()) {
      return false;
    }
    if (TellsApart(plan) || (reaches_any_column && TellsApart(plan))) {
      return true;
    }
    return condition && Compare(*condition) == Results::DIFFERENT;
  }

 private:
  bool TellsApart(const LogicalOperator& op) {
    if (absl::c_any_of(op.children,
                       [&](const std::unique_ptr<LogicalOperator>& child) {
                         return child && TellsApart(*child);
                       })) {
      return true;
    }
    const bool compares_values =
      op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
      op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
      op.type == LogicalOperatorType::LOGICAL_ORDER_BY;
    bool tells_apart = false;
    const auto computes = [&](const Expression& expression,
                              std::optional<ColumnBinding> output) {
      const auto results = Compare(expression);
      tells_apart = tells_apart || results == Results::DIFFERENT;
      if (results != Results::EQUAL || compares_values) {
        return;
      }
      tells_apart =
        tells_apart || ShowsRepresentation(expression.GetReturnType());
      if (output) {
        columns.insert(*output);
      } else {
        reaches_any_column = true;
      }
    };
    const auto compute_all =
      [&](const std::vector<std::unique_ptr<Expression>>& expressions,
          TableIndex table) {
        for (idx_t i = 0; i < expressions.size(); i++) {
          computes(*expressions[i], ColumnBinding(table, ProjectionIndex(i)));
        }
      };
    switch (op.type) {
      case LogicalOperatorType::LOGICAL_PROJECTION:
        compute_all(op.expressions, op.Cast<LogicalProjection>().table_index);
        break;
      case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
        auto& aggregate = op.Cast<LogicalAggregate>();
        compute_all(aggregate.groups, aggregate.group_index);
        compute_all(aggregate.expressions, aggregate.aggregate_index);
        break;
      }
      case LogicalOperatorType::LOGICAL_WINDOW:
        compute_all(op.expressions, op.Cast<LogicalWindow>().window_index);
        break;
      case LogicalOperatorType::LOGICAL_UNNEST:
        compute_all(op.expressions, op.Cast<LogicalUnnest>().unnest_index);
        break;
      case LogicalOperatorType::LOGICAL_FILTER:
      case LogicalOperatorType::LOGICAL_LIMIT:
      case LogicalOperatorType::LOGICAL_ORDER_BY:
      case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      case LogicalOperatorType::LOGICAL_ANY_JOIN:
      case LogicalOperatorType::LOGICAL_ASOF_JOIN:
      case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
        LogicalOperatorVisitor::EnumerateExpressions(
          op, [&](const std::unique_ptr<Expression>* expression) {
            computes(**expression, std::nullopt);
          });
        break;
      default:
        LogicalOperatorVisitor::EnumerateExpressions(
          op, [&](const std::unique_ptr<Expression>* expression) {
            computes(**expression, std::nullopt);
          });
        reaches_any_column =
          reaches_any_column ||
          absl::c_any_of(op.children, [&](const auto& child) {
            return child && ReturnsOuterValue(*child);
          });
        break;
    }
    return tells_apart;
  }

  bool ReturnsOuterValue(LogicalOperator& op) const {
    return absl::c_any_of(
      op.GetColumnBindings(),
      [&](const ColumnBinding column) { return columns.contains(column); });
  }

  Results Compare(const Expression& expr) {
    const auto results = CompareUntyped(expr);
    return results == Results::EQUAL &&
               BoundComparisonExpression::EqualityPreservesValueRepresentation(
                 expr.GetReturnType())
             ? Results::IDENTICAL
             : results;
  }

  Results CompareUntyped(const Expression& expr) {
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
      const bool may_differ =
        columns.contains(expr.Cast<BoundColumnRefExpression>().Binding()) ||
        (reaches_any_column && HoldsFloats(expr.GetReturnType()));
      return may_differ ? Results::EQUAL : Results::IDENTICAL;
    }
    auto results = Results::IDENTICAL;
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
      auto& subquery = expr.Cast<BoundSubqueryExpression>();
      auto& plan = subquery.Subquery().plan;
      if (!plan || TellsApart(*plan)) {
        return Results::DIFFERENT;
      }
      results = ReturnsOuterValue(*plan) ? Results::EQUAL : Results::IDENTICAL;
    }
    bool only_floats = true;
    idx_t child_idx = 0;
    bool divides_by_equal = false;
    ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
      const auto child_results = Compare(child);
      results = std::max(results, child_results);
      only_floats = only_floats && (child_results == Results::IDENTICAL ||
                                    HoldsFloats(child.GetReturnType()));
      divides_by_equal = divides_by_equal ||
                         (child_idx++ == 1 && child_results == Results::EQUAL);
    });
    if (results != Results::EQUAL) {
      return results;
    }
    switch (expr.GetExpressionClass()) {
      case ExpressionClass::BOUND_SUBQUERY:
      case ExpressionClass::BOUND_OPERATOR:
      case ExpressionClass::BOUND_CONJUNCTION:
      case ExpressionClass::BOUND_CASE:
      case ExpressionClass::BOUND_UNNEST:
        return Results::EQUAL;
      case ExpressionClass::BOUND_AGGREGATE:
      case ExpressionClass::BOUND_WINDOW:
        return only_floats ? Results::EQUAL : Results::DIFFERENT;
      case ExpressionClass::BOUND_FUNCTION:
        break;
      default:
        return Results::DIFFERENT;
    }
    if (BoundComparisonExpression::IsComparison(expr) ||
        expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
      return Results::IDENTICAL;
    }
    if (BoundCastExpression::IsCast(expr)) {
      return only_floats && expr.GetReturnType().IsNumeric()
               ? Results::EQUAL
               : Results::DIFFERENT;
    }
    const std::string_view name = expr.Cast<BoundFunctionExpression>()
                                    .Function()
                                    .GetName()
                                    .GetIdentifierName();
    if (name == "normalized_interval" || name == "variant_comparator") {
      return Results::IDENTICAL;
    }
    if (IsPower(name)) {
      auto& children = expr.Cast<BoundFunctionExpression>().GetChildren();
      return only_floats && children.size() == 2 &&
                 (IsPositiveConstant(*children[1]) ||
                  Compare(*children[0]) == Results::IDENTICAL)
               ? Results::EQUAL
               : Results::DIFFERENT;
    }
    if (!KeepsEquality(name) ||
        (IsDivision(name) && divides_by_equal && !zero_divisor_fails)) {
      return Results::DIFFERENT;
    }
    return only_floats || name.starts_with("struct_extract") || name == "row"
             ? Results::EQUAL
             : Results::DIFFERENT;
  }

  const bool zero_divisor_fails;
  bool reaches_any_column = false;
  column_binding_set_t columns;
};

}  // namespace

bool TellsEqualValuesApart(ClientContext& context,
                           const CorrelatedColumns& columns,
                           const LogicalOperator& plan,
                           optional_ptr<const Expression> condition) {
  return EqualOuterValues(context, columns).TellsApart(plan, condition);
}

}  // namespace duckdb
