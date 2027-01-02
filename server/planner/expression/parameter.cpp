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

#include "server/planner/expression/parameter.hpp"

#include <absl/strings/str_cat.h>

#include <string>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {

BoundParameterExpression::BoundParameterExpression(
  const duckdb::Identifier& identifier)
  : Expression(ExpressionType::VALUE_PARAMETER,
               ExpressionClass::BOUND_PARAMETER,
               LogicalType(LogicalTypeId::UNKNOWN)),
    identifier(identifier) {}

std::unique_ptr<Expression> BoundParameterExpression::OfResult(
  const duckdb::Identifier& name, const LogicalType& type) {
  auto result = std::make_unique<BoundParameterExpression>(name);
  result->parameter_data = std::make_shared<BoundParameterData>(Value{}, type);
  result->SetReturnType(type);
  return result;
}

bool BoundParameterExpression::IsUntyped(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_PARAMETER &&
         expr.GetReturnType().IsUnknown();
}

void BoundParameterExpression::TakeKnownType(Expression& expr) {
  if (!IsUntyped(expr)) {
    return;
  }
  auto& parameter = downCast<BoundParameterExpression>(expr);
  if (const auto& known = parameter.parameter_data->return_type;
      known.IsValid()) {
    parameter.SetReturnType(known);
  }
}

void BoundParameterExpression::TakeType(Expression& expr,
                                        const LogicalType& type) {
  TakeKnownType(expr);
  if (!IsUntyped(expr)) {
    return;
  }
  auto& parameter = downCast<BoundParameterExpression>(expr);
  if (parameter.parameter_data->return_type.IsUnknown()) {
    parameter.parameter_data->return_type = type.WithBases();
  }
  parameter.SetReturnType(type.WithBases());
}

bool BoundParameterExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundParameterExpression>(other_p);
  return identifier == other.identifier;
}

void BoundParameterExpression::HashNode(absl::Hasher& hasher) const {
  Expression::HashNode(hasher);
  hasher.Add(identifier);
}

std::unique_ptr<Expression> BoundParameterExpression::Copy() const {
  auto result = std::make_unique<BoundParameterExpression>(identifier);
  result->parameter_data = parameter_data;
  result->return_type = return_type;
  result->CopyProperties(*this);
  return std::move(result);
}

}  // namespace duckdb
