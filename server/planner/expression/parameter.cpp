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

#include "iresearch/types/hash.hpp"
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

hash_t BoundParameterExpression::NodeHash() const {
  hash_t result = Expression::NodeHash();
  result =
    CombineHash(duckdb::Hash(identifier.c_str(), identifier.size()), result);
  return result;
}

std::unique_ptr<Expression> BoundParameterExpression::Copy() const {
  auto result = std::make_unique<BoundParameterExpression>(identifier);
  result->parameter_data = parameter_data;
  result->return_type = return_type;
  result->CopyProperties(*this);
  return std::move(result);
}

}  // namespace duckdb
