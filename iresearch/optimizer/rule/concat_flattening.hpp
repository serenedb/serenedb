#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

class BoundFunctionExpression;

class ConcatFlatteningRule : public Rule {
public:
	explicit ConcatFlatteningRule(ExpressionRewriter &rewriter);

	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;

	static bool IsConcatOperator(const BoundFunctionExpression &function);
};

} // namespace duckdb
