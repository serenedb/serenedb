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

#include "server/planner/expression/function.hpp"

namespace duckdb {

//! The BoundComparisonExpression has been moved to a function expression
//! This class exists only as a set of helper methods
struct BoundComparisonExpression {
  static bool IsComparison(ExpressionType type);
  static bool IsComparison(const Expression& expr);

  static const Expression& Left(
    const BoundFunctionExpression& comparison_expr) {
    return *comparison_expr.GetChildren()[0];
  }
  static const Expression& Right(
    const BoundFunctionExpression& comparison_expr) {
    return *comparison_expr.GetChildren()[1];
  }

  struct Sides {
    const Expression& left;
    const Expression& right;
    ExpressionType type;
  };
  static Sides ConstantOnTheRight(
    const BoundFunctionExpression& comparison_expr);
  static Sides ConstantOnTheRight(const Expression& left,
                                  const Expression& right, ExpressionType type);

  static std::unique_ptr<Expression>& LeftMutable(
    BoundFunctionExpression& comparison_expr) {
    return comparison_expr.GetChildrenMutable()[0];
  }
  static std::unique_ptr<Expression>& RightMutable(
    BoundFunctionExpression& comparison_expr) {
    return comparison_expr.GetChildrenMutable()[1];
  }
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
};

}  // namespace duckdb
