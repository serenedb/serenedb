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

#include <span>

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

// The Comparison Simplification rule rewrites comparisons with a constant NULL
// (i.e. [x = NULL] => [NULL])
class ComparisonSimplificationRule : public Rule {
 public:
  explicit ComparisonSimplificationRule(ExpressionRewriter& rewriter);

  std::unique_ptr<Expression> Apply(
    LogicalOperator& op,
    std::span<const std::reference_wrapper<Expression>> bindings,
    bool& changes_made, bool is_root) override;
};

//! Rewrites top-level filter equality between row constructors into scalar
//! equalities.
class RowComparisonSimplificationRule : public Rule {
 public:
  explicit RowComparisonSimplificationRule(ExpressionRewriter& rewriter);

  std::unique_ptr<Expression> Apply(
    LogicalOperator& op,
    std::span<const std::reference_wrapper<Expression>> bindings,
    bool& changes_made, bool is_root) override;
};

}  // namespace duckdb
