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
	explicit InvokeInliningRule(ExpressionRewriter &rewriter);

	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;

	static void InlinePredicate(std::unique_ptr<Expression> &predicate);
};

} // namespace duckdb
