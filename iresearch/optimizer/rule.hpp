//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/matcher/expression_matcher.hpp"

namespace duckdb {
class ExpressionRewriter;

class Rule {
public:
	virtual ~Rule() = default;

	//! The expression matcher of the rule
	std::unique_ptr<const ExpressionMatcher> root;

	virtual std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                          std::vector<std::reference_wrapper<Expression>> &bindings,
	                                          bool &fixed_point, bool is_root) const = 0;
};

} // namespace duckdb
