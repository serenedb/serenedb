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

#include "iresearch/planner/expression/bound_parameter_expression.hpp"

#include <absl/strings/str_cat.h>

#include <string>

#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BoundParameterExpression::BoundParameterExpression(
  const duckdb::Identifier& identifier)
  : Expression(ExpressionType::VALUE_PARAMETER,
               ExpressionClass::BOUND_PARAMETER,
               LogicalType(LogicalTypeId::UNKNOWN)),
    identifier(identifier) {}

bool BoundParameterExpression::IsScalar() const { return true; }
bool BoundParameterExpression::HasParameter() const { return true; }
bool BoundParameterExpression::IsFoldable() const { return false; }

std::string BoundParameterExpression::ToString() const {
  return absl::StrCat("$", identifier.GetIdentifierName());
}

bool BoundParameterExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundParameterExpression>(other_p);
  return identifier == other.identifier;
}

absl::HashState BoundParameterExpression::HashNode(
  absl::HashState state) const {
  return absl::HashState::combine(Expression::HashNode(std::move(state)),
                                  identifier);
}

std::unique_ptr<Expression> BoundParameterExpression::Copy() const {
  auto result = std::make_unique<BoundParameterExpression>(identifier);
  result->parameter_data = parameter_data;
  result->return_type = return_type;
  result->CopyProperties(*this);
  return std::move(result);
}

}  // namespace duckdb
