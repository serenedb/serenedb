//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/empty_needle_removal.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

// Simplifies string functions with a foldable empty-string argument.
class EmptyNeedleRemovalRule : public Rule {
public:
	explicit EmptyNeedleRemovalRule(ExpressionRewriter &rewriter);

	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;
};

// Simplifies replace(input, needle, needle) to input.
class NoopReplaceRemovalRule : public Rule {
public:
	explicit NoopReplaceRemovalRule(ExpressionRewriter &rewriter);

	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;
};

} // namespace duckdb
