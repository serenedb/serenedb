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

// The Comparison Simplification rule rewrites comparisons with a constant NULL
// (i.e. [x = NULL] => [NULL])
class ComparisonSimplificationRule : public Rule {
 public:
  ComparisonSimplificationRule();

  std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& changes_made, bool is_root) const override;
};

//! Rewrites top-level filter equality between row constructors into scalar
//! equalities.
class RowComparisonSimplificationRule : public Rule {
 public:
  RowComparisonSimplificationRule();

  std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& changes_made, bool is_root) const override;
};

}  // namespace duckdb
