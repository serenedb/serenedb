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

namespace duckdb {

// The MoveConstantsRule moves constants to the same side of an expression, e.g.
// if we have an expression x + 1 = 5000 then this will turn it into x = 4999.
class MoveConstantsRule : public Rule {
 public:
  MoveConstantsRule();

  std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& changes_made, bool is_root) const override;
};

// The MoveUnaryMinusRule moves constants across a unary minus, e.g. -x < -5
// becomes x > 5.
class MoveUnaryMinusRule : public Rule {
 public:
  MoveUnaryMinusRule();

  std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& changes_made, bool is_root) const override;
};

}  // namespace duckdb
