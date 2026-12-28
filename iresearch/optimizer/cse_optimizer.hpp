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

#include "iresearch/optimizer/rule.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"

namespace duckdb {

class Binder;
struct CSEReplacementState;

//! The CommonSubExpression optimizer traverses the expressions of a
//! LogicalOperator to look for duplicate expressions if there are any, it
//! pushes a projection under the operator that resolves these expressions
class CommonSubExpressionOptimizer : public LogicalOperatorVisitor {
 public:
  explicit CommonSubExpressionOptimizer(Binder& binder) : binder(binder) {}

 public:
  void VisitOperator(LogicalOperator& op) override;

 private:
  //! First iteration: count how many times each expression occurs
  void CountExpressions(const Expression& expr, idx_t position,
                        bool conditional, CSEReplacementState& state);
  //! Second iteration: perform the actual replacement of the duplicate
  //! expressions with common subexpressions nodes
  void PerformCSEReplacement(std::unique_ptr<Expression>& expr, idx_t position,
                             CSEReplacementState& state);

  //! Main method to extract common subexpressions
  void ExtractCommonSubExpressions(LogicalOperator& op);

 private:
  Binder& binder;
};

}  // namespace duckdb
