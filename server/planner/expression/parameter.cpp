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
