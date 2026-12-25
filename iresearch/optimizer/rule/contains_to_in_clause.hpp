#pragma once
#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

class ContainsToInClauseRule : public Rule {
public:
	explicit ContainsToInClauseRule(ExpressionRewriter &rewriter);
	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;
};

} // namespace duckdb
