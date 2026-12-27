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

#include "iresearch/planner/expression/bound_conjunction_expression.hpp"

#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression_util.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BoundConjunctionExpression::BoundConjunctionExpression(ExpressionType type)
  : Expression(type, ExpressionClass::BOUND_CONJUNCTION, LogicalType::BOOLEAN) {
}

BoundConjunctionExpression::BoundConjunctionExpression(
  ExpressionType type, std::unique_ptr<Expression> left,
  std::unique_ptr<Expression> right)
  : BoundConjunctionExpression(type) {
  children.push_back(std::move(left));
  children.push_back(std::move(right));
}

std::unique_ptr<Expression> BoundConjunctionExpression::Create(
  ExpressionType type, std::vector<std::unique_ptr<Expression>> children) {
  D_ASSERT(!children.empty());
  if (children.size() == 1) {
    return std::move(children[0]);
  }
  auto result = std::make_unique<BoundConjunctionExpression>(type);
  result->children = std::move(children);
  return std::move(result);
}

std::string BoundConjunctionExpression::ToString() const {
  return ConjunctionExpression::ToString<BoundConjunctionExpression,
                                         Expression>(*this);
}

bool BoundConjunctionExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundConjunctionExpression>(other_p);
  return ExpressionUtil::SetEquals(children, other.children);
}

bool BoundConjunctionExpression::PropagatesNullValues() const { return false; }

std::unique_ptr<Expression> BoundConjunctionExpression::Copy() const {
  auto copy = std::make_unique<BoundConjunctionExpression>(type);
  for (auto& expr : children) {
    copy->children.push_back(expr->Copy());
  }
  copy->CopyProperties(*this);
  return std::move(copy);
}

}  // namespace duckdb
