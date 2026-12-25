#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

class BoundFunctionExpression;

class ConcatFlatteningRule : public Rule {
public:
	ConcatFlatteningRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;

	static bool IsConcatOperator(const BoundFunctionExpression &function);
};

} // namespace duckdb
