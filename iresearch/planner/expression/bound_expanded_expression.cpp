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

#include "iresearch/planner/expression/bound_expanded_expression.hpp"

namespace duckdb {

BoundExpandedExpression::BoundExpandedExpression(
  std::vector<std::unique_ptr<Expression>> expanded_expressions_p)
  : Expression(ExpressionType::BOUND_EXPANDED, ExpressionClass::BOUND_EXPANDED,
               LogicalType::INTEGER),
    children(std::move(expanded_expressions_p)) {}

std::string BoundExpandedExpression::ToString() const {
  return "BOUND_EXPANDED";
}

bool BoundExpandedExpression::Equals(const BaseExpression& other_p) const {
  return this == &other_p;
}

std::unique_ptr<Expression> BoundExpandedExpression::Copy() const {
  throw SerializationException("Cannot copy BoundExpandedExpression");
}

}  // namespace duckdb
