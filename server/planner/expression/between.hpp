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

#pragma once

#include "server/planner/expression/expression.hpp"

namespace duckdb {

class BoundFunctionExpression;

//! The BoundBetweenExpression has been moved to a function expression
//! This class exists only as a set of helper methods
struct BoundBetweenExpression {
  static std::unique_ptr<Expression> Create(std::unique_ptr<Expression> input,
                                            std::unique_ptr<Expression> lower,
                                            std::unique_ptr<Expression> upper,
                                            bool lower_inclusive,
                                            bool upper_inclusive);

  static bool LowerInclusive(const BoundFunctionExpression& between_expr);
  static bool UpperInclusive(const BoundFunctionExpression& between_expr);
  //! Whether the expression contains the bind data owned by the built-in
  //! BETWEEN implementation
  static bool HasValidBindData(const BoundFunctionExpression& between_expr);

  static const Expression& Input(const BoundFunctionExpression& between_expr);
  static const Expression& LowerBound(
    const BoundFunctionExpression& between_expr);
  static const Expression& UpperBound(
    const BoundFunctionExpression& between_expr);

  static std::unique_ptr<Expression>& InputMutable(
    BoundFunctionExpression& between_expr);
  static std::unique_ptr<Expression>& LowerBoundMutable(
    BoundFunctionExpression& between_expr);
  static std::unique_ptr<Expression>& UpperBoundMutable(
    BoundFunctionExpression& between_expr);

  static ExpressionType LowerComparisonType(
    const BoundFunctionExpression& between_expr) {
    return LowerInclusive(between_expr)
             ? ExpressionType::COMPARE_GREATERTHANOREQUALTO
             : ExpressionType::COMPARE_GREATERTHAN;
  }
  static ExpressionType UpperComparisonType(
    const BoundFunctionExpression& between_expr) {
    return UpperInclusive(between_expr)
             ? ExpressionType::COMPARE_LESSTHANOREQUALTO
             : ExpressionType::COMPARE_LESSTHAN;
  }
};

}  // namespace duckdb
