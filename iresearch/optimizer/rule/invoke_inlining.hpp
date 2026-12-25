//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/invoke_inlining.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

class InvokeInliningRule : public Rule {
public:
	InvokeInliningRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;

	static void InlinePredicate(std::unique_ptr<Expression> &predicate);
};

} // namespace duckdb
