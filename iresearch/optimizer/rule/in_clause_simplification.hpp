//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/in_clause_simplification.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

// The in clause simplification rule rewrites cases where left is a column ref with a cast and right are constant values
class InClauseSimplificationRule : public Rule {
public:
	InClauseSimplificationRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;
};

// The in enum simplification rule rewrites cases where a left enum::VARCHAR is compared with right string literals
class InEnumSimplificationRule : public Rule {
public:
	InEnumSimplificationRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;
};

// The enum equals simplification rule rewrites cases where a left enum::VARCHAR is compared a right string literal
class EnumCompareSimplificationRule : public Rule {
public:
	EnumCompareSimplificationRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;
};

} // namespace duckdb
