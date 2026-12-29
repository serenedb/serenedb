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

#include "server/remote/iceberg/planning/expression.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/remote/iceberg/metadata/type.hpp"

namespace duckdb {

rest_api_objects::Term IcebergExpression::ReferenceExpression(
  std::string_view column_name) {
  rest_api_objects::Term result;
  result.reference.emplace();
  result.reference->value = column_name;
  return result;
}

std::unique_ptr<rest_api_objects::Expression>
IcebergExpression::LiteralExpression(std::string_view type,
                                     std::string_view column_name,
                                     const Value& value) {
  if (value.IsNull()) {
    return nullptr;
  }
  if (value.type().id() == LogicalTypeId::UUID) {
    return UnaryExpression("not-null", column_name);
  }
  auto result = std::make_unique<rest_api_objects::Expression>();
  result->literal_expression.emplace();
  result->literal_expression->type.value = type;
  result->literal_expression->term = ReferenceExpression(column_name);
  try {
    result->literal_expression->value =
      IcebergTypeHelper::PrimitiveTypeFromValue(value);
  } catch (...) {
    return nullptr;
  }
  return result;
}

std::unique_ptr<rest_api_objects::Expression>
IcebergExpression::UnaryExpression(std::string_view type,
                                   std::string_view column_name) {
  auto result = std::make_unique<rest_api_objects::Expression>();
  result->unary_expression.emplace();
  result->unary_expression->type.value = type;
  result->unary_expression->term = ReferenceExpression(column_name);
  return result;
}

std::unique_ptr<rest_api_objects::Expression> IcebergExpression::SetExpression(
  std::string_view type, std::string_view column_name,
  std::span<const std::reference_wrapper<const Value>> values) {
  if (!values.empty() &&
      values.front().get().type().id() == LogicalTypeId::UUID) {
    return UnaryExpression("not-null", column_name);
  }
  auto result = std::make_unique<rest_api_objects::Expression>();
  result->set_expression.emplace();
  result->set_expression->type.value = type;
  result->set_expression->term = ReferenceExpression(column_name);
  result->set_expression->values.reserve(values.size());
  for (auto& value : values) {
    try {
      result->set_expression->values.push_back(
        IcebergTypeHelper::PrimitiveTypeFromValue(value.get()));
    } catch (...) {
      return nullptr;
    }
  }
  return result;
}

std::unique_ptr<rest_api_objects::Expression>
IcebergExpression::JoinExpressions(
  std::string_view type, std::unique_ptr<rest_api_objects::Expression> left,
  std::unique_ptr<rest_api_objects::Expression> right) {
  if (!left) {
    return right;
  }
  if (!right) {
    return left;
  }
  auto result = std::make_unique<rest_api_objects::Expression>();
  result->and_or_expression.emplace();
  result->and_or_expression->type.value = type;
  result->and_or_expression->left = std::move(left);
  result->and_or_expression->right = std::move(right);
  return result;
}

std::string_view IcebergExpression::GetComparisonType(ExpressionType type,
                                                      bool flip) {
  switch (type) {
    case ExpressionType::COMPARE_EQUAL:
      return "eq";
    case ExpressionType::COMPARE_NOTEQUAL:
      return "not-eq";
    case ExpressionType::COMPARE_LESSTHAN:
      return flip ? "gt" : "lt";
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return flip ? "gt-eq" : "lt-eq";
    case ExpressionType::COMPARE_GREATERTHAN:
      return flip ? "lt" : "gt";
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return flip ? "lt-eq" : "gt-eq";
    default:
      return {};
  }
}

std::unique_ptr<rest_api_objects::Expression>
IcebergExpression::TryConvertFilter(const Expression& expr,
                                    std::string_view column_name) {
  //! An optional filter wraps a predicate the scan may skip for performance but
  //! that the query still implies, so the wrapped predicate is safe to send. IN
  //! lists arrive in this shape.
  if (const auto child = ExpressionFilter::GetOptionalFilterChild(expr)) {
    return TryConvertFilter(*child, column_name);
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
    auto& conjunction = downCast<BoundConjunctionExpression>(expr);
    const bool is_and =
      expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND;
    std::unique_ptr<rest_api_objects::Expression> result;
    for (auto& child : conjunction.GetChildren()) {
      auto converted = TryConvertFilter(*child, column_name);
      if (!converted) {
        // Dropping an unsupported conjunct is safe; dropping an OR branch is
        // not.
        if (!is_and) {
          return nullptr;
        }
        continue;
      }
      result = JoinExpressions(is_and ? "and" : "or", std::move(result),
                               std::move(converted));
    }
    return result;
  }
  if (BoundComparisonExpression::IsComparison(expr)) {
    auto& comparison = downCast<BoundFunctionExpression>(expr);
    auto& left = BoundComparisonExpression::Left(comparison);
    auto& right = BoundComparisonExpression::Right(comparison);
    bool flip = false;
    optional_ptr<const BoundConstantExpression> constant;
    if (left.GetExpressionClass() == ExpressionClass::BOUND_REF &&
        right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
      constant = &downCast<BoundConstantExpression>(right);
    } else if (right.GetExpressionClass() == ExpressionClass::BOUND_REF &&
               left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
      constant = &downCast<BoundConstantExpression>(left);
      flip = true;
    } else {
      return nullptr;
    }
    const auto type = GetComparisonType(expr.GetExpressionType(), flip);
    return type.empty()
             ? nullptr
             : LiteralExpression(type, column_name, constant->GetValue());
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
    auto& op = downCast<BoundOperatorExpression>(expr);
    auto expression_type = expr.GetExpressionType();
    if (expression_type == ExpressionType::COMPARE_IN) {
      //! IN has the column as its first child, followed by one child per value
      //! in the set.
      auto& children = op.GetChildren();
      if (children.size() < 2 ||
          children[0]->GetExpressionClass() != ExpressionClass::BOUND_REF) {
        return nullptr;
      }
      std::vector<std::reference_wrapper<const Value>> values;
      values.reserve(children.size() - 1);
      for (idx_t i = 1; i < children.size(); i++) {
        if (children[i]->GetExpressionClass() !=
            ExpressionClass::BOUND_CONSTANT) {
          return nullptr;
        }
        auto& constant = downCast<BoundConstantExpression>(*children[i]);
        if (constant.GetValue().IsNull()) {
          //! A NULL in the set makes the comparison unknown rather than false;
          //! leave the set alone.
          return nullptr;
        }
        values.emplace_back(constant.GetValue());
      }
      return SetExpression("in", column_name, values);
    }
    if (op.GetChildren().size() != 1 ||
        op.GetChildren()[0]->GetExpressionClass() !=
          ExpressionClass::BOUND_REF) {
      return nullptr;
    }
    if (expression_type == ExpressionType::OPERATOR_IS_NULL) {
      return UnaryExpression("is-null", column_name);
    }
    if (expression_type == ExpressionType::OPERATOR_IS_NOT_NULL) {
      return UnaryExpression("not-null", column_name);
    }
  }
  return nullptr;
}

}  // namespace duckdb
