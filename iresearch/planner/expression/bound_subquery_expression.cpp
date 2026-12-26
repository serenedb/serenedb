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

#include "iresearch/planner/expression/bound_subquery_expression.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

BoundSubqueryExpression::BoundSubqueryExpression(LogicalType return_type)
  : Expression(ExpressionType::SUBQUERY, ExpressionClass::BOUND_SUBQUERY,
               std::move(return_type)) {}

std::string BoundSubqueryExpression::ToString() const { return "SUBQUERY"; }

bool BoundSubqueryExpression::Equals(const BaseExpression& other_p) const {
  // equality between bound subqueries not implemented currently
  return this == &other_p;
}

std::unique_ptr<Expression> BoundSubqueryExpression::Copy() const {
  throw SerializationException("Cannot copy BoundSubqueryExpression");
}

bool BoundSubqueryExpression::PropagatesNullValues() const {
  // TODO this can be optimized further by checking the actual subquery node
  return false;
}

bool BoundSubqueryExpression::IsNodeVolatile() const {
  return subquery.plan && subquery.plan->HasVolatileExpressions();
}

}  // namespace duckdb
