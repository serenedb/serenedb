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

#include "server/planner/expression/expanded.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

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
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Cannot copy BoundExpandedExpression"));
}

}  // namespace duckdb
