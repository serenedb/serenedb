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

//! Rewrites `f(col) OP const` into a direct range predicate on `col` when `f`
//! is a monotone (ArgProperties) unary function over an exact integer/date
//! column. The preimage boundary is found by bisecting the column's value
//! domain, generalizing the hand-written inverses in move_constants /
//! date_trunc_simplification / timestamp_comparison. Exact-or-bail: if an exact
//! boundary cannot be established the rule leaves the expression untouched.
class MonotonePreimageRule : public Rule {
 public:
  explicit MonotonePreimageRule(ExpressionRewriter& rewriter);

  std::unique_ptr<Expression> Apply(
    LogicalOperator& op,
    std::span<const std::reference_wrapper<Expression>> bindings,
    bool& changes_made, bool is_root) override;
};

}  // namespace duckdb
