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

#include "iresearch/planner/expression/bound_operator_expression.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BoundOperatorExpression::BoundOperatorExpression(ExpressionType type,
                                                 LogicalType return_type)
  : Expression(type, ExpressionClass::BOUND_OPERATOR, std::move(return_type)) {}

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
