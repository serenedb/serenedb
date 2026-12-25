//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/monotone_preimage.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

//! Rewrites `f(col) OP const` into a direct range predicate on `col` when `f` is a monotone
//! (ArgProperties) unary function over an exact integer/date column. The preimage boundary is
//! found by bisecting the column's value domain, generalizing the hand-written inverses in
//! move_constants / date_trunc_simplification / timestamp_comparison. Exact-or-bail: if an exact
//! boundary cannot be established the rule leaves the expression untouched.
class MonotonePreimageRule : public Rule {
public:
	MonotonePreimageRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;
};

} // namespace duckdb
