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

#include "server/planner/expression/conjunction.hpp"

#include <ranges>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression_util.hpp"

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

std::unique_ptr<Expression> BoundConjunctionExpression::Combine(
  ExpressionType type, std::unique_ptr<Expression> left,
  std::unique_ptr<Expression> right) {
  if (!left || !right) {
    return left ? std::move(left) : std::move(right);
  }
  if (left->GetExpressionType() == type) {
    auto& children = downCast<BoundConjunctionExpression>(*left).children;
    if (right->GetExpressionType() == type) {
      children.append_range(std::views::as_rvalue(
        downCast<BoundConjunctionExpression>(*right).children));
    } else {
      children.push_back(std::move(right));
    }
    return left;
  }
  if (right->GetExpressionType() == type) {
    auto& children = downCast<BoundConjunctionExpression>(*right).children;
    children.insert(children.begin(), std::move(left));
    return right;
  }
  return std::make_unique<BoundConjunctionExpression>(type, std::move(left),
                                                      std::move(right));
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
