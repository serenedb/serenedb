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

#include "server/planner/expression/subquery.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/planner/operator/operator.hpp"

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
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Cannot copy BoundSubqueryExpression"));
}

bool BoundSubqueryExpression::PropagatesNullValues() const {
  // TODO this can be optimized further by checking the actual subquery node
  return false;
}

bool BoundSubqueryExpression::IsNodeVolatile() const {
  return subquery.plan && subquery.plan->HasVolatileExpressions();
}

}  // namespace duckdb
