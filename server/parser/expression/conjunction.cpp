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

#include "server/parser/expression/conjunction.hpp"

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "server/parser/expression_util.hpp"

namespace duckdb {

ConjunctionExpression::ConjunctionExpression()
  : ParsedExpression(ExpressionType::INVALID, ExpressionClass::CONJUNCTION) {}

ConjunctionExpression::ConjunctionExpression(ExpressionType type)
  : ParsedExpression(type, ExpressionClass::CONJUNCTION) {}

ConjunctionExpression::ConjunctionExpression(
  ExpressionType type, std::vector<std::unique_ptr<ParsedExpression>> children)
  : ParsedExpression(type, ExpressionClass::CONJUNCTION) {
  for (auto& child : children) {
    AddExpression(std::move(child));
  }
}

ConjunctionExpression::ConjunctionExpression(
  ExpressionType type, std::unique_ptr<ParsedExpression> left,
  std::unique_ptr<ParsedExpression> right)
  : ParsedExpression(type, ExpressionClass::CONJUNCTION) {
  AddExpression(std::move(left));
  AddExpression(std::move(right));
}

void ConjunctionExpression::VerifyType(const Deserializer& deserializer) const {
  if (type != ExpressionType::CONJUNCTION_AND &&
      type != ExpressionType::CONJUNCTION_OR) {
    deserializer.ThrowInvalid(absl::StrCat("A conjunction can't be of type ",
                                           magic_enum::enum_name(type)));
  }
}

void ConjunctionExpression::AddExpression(
  std::unique_ptr<ParsedExpression> expr) {
  if (expr->GetExpressionType() == type) {
    // expr is a conjunction of the same type: merge the expression lists
    // together
    auto& other = downCast<ConjunctionExpression>(*expr);
    for (auto& child : other.children) {
      children.push_back(std::move(child));
    }
  } else {
    children.push_back(std::move(expr));
  }
}

std::unique_ptr<ParsedExpression> ConjunctionExpression::Conjoin(
  std::unique_ptr<ParsedExpression> left,
  std::unique_ptr<ParsedExpression> right) {
  if (!left) {
    return right;
  }
  if (!right) {
    return left;
  }
  if (left->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    downCast<ConjunctionExpression>(*left).AddExpression(std::move(right));
    return left;
  }
  return std::make_unique<ConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND, std::move(left), std::move(right));
}

std::unique_ptr<ParsedExpression> ConjunctionExpression::Conjoin(
  std::vector<std::unique_ptr<ParsedExpression>> predicates) {
  if (predicates.empty()) {
    return nullptr;
  }
  if (predicates.size() == 1) {
    return std::move(predicates[0]);
  }
  return std::make_unique<ConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND, std::move(predicates));
}

std::string ConjunctionExpression::ToString() const {
  return ToString<ConjunctionExpression, ParsedExpression>(*this);
}

}  // namespace duckdb
