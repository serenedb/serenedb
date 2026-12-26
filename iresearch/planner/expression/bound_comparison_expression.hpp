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

#pragma once

#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

class Binder;

//! The BoundComparisonExpression has been moved to a function expression
//! This class exists only as a set of helper methods
struct BoundComparisonExpression {
  static bool IsComparison(ExpressionType type);
  static bool IsComparison(const Expression& expr);

  static const Expression& Left(const BoundFunctionExpression& comparison_expr);
  static const Expression& Right(
    const BoundFunctionExpression& comparison_expr);

  static std::unique_ptr<Expression>& LeftMutable(
    BoundFunctionExpression& between_expr);
  static std::unique_ptr<Expression>& RightMutable(
    BoundFunctionExpression& between_expr);
  static std::unique_ptr<Expression> Create(ExpressionType type,
                                            std::unique_ptr<Expression> left,
                                            std::unique_ptr<Expression> right);

  //! Flip the comparison type, updating both the expression type and the bind
  //! data. Use instead of SetExpressionTypeUnsafe to keep the two in sync.
  static void FlipType(BoundFunctionExpression& comparison_expr);
  //! Set the comparison type, updating both the expression type and the bind
  //! data. Use instead of SetExpressionTypeUnsafe to keep the two in sync.
  static void SetType(BoundFunctionExpression& comparison_expr,
                      ExpressionType new_type);

  static LogicalType BindComparison(ClientContext& context,
                                    const LogicalType& left_type,
                                    const LogicalType& right_type,
                                    ExpressionType comparison_type);
  static bool TryBindComparison(ClientContext& context,
                                const LogicalType& left_type,
                                const LogicalType& right_type,
                                LogicalType& result_type,
                                ExpressionType comparison_type);
  //! Casts one side of a comparison to the type both sides are compared in. A
  //! text that is no value of an enum becomes NULL.
  static std::unique_ptr<Expression> CastOperand(
    Binder& binder, std::unique_ptr<Expression> operand,
    const LogicalType& type);
};

}  // namespace duckdb
