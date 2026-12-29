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

#include "server/planner/expression/operator.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/expression/operator.hpp"

namespace duckdb {

BoundOperatorExpression::BoundOperatorExpression(ExpressionType type,
                                                 LogicalType return_type)
  : Expression(type, ExpressionClass::BOUND_OPERATOR, std::move(return_type)) {}

BoundOperatorExpression::BoundOperatorExpression(
  ExpressionType type, std::unique_ptr<Expression> child)
  : BoundOperatorExpression(type, LogicalType::BOOLEAN) {
  children.push_back(std::move(child));
}

BoundOperatorExpression::BoundOperatorExpression(
  ExpressionType type, LogicalType return_type,
  std::unique_ptr<Expression> left, std::unique_ptr<Expression> right)
  : BoundOperatorExpression(type, std::move(return_type)) {
  children.push_back(std::move(left));
  children.push_back(std::move(right));
}

std::string BoundOperatorExpression::ToString() const {
  return OperatorExpression::ToString<BoundOperatorExpression>(*this);
}

bool BoundOperatorExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundOperatorExpression>(other_p);
  if (!Expression::ListEquals(children, other.children)) {
    return false;
  }
  return true;
}

std::unique_ptr<Expression> BoundOperatorExpression::Copy() const {
  auto copy = std::make_unique<BoundOperatorExpression>(type, return_type);
  copy->CopyProperties(*this);
  for (auto& child : children) {
    copy->children.push_back(child->Copy());
  }
  return std::move(copy);
}

}  // namespace duckdb
