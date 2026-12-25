#pragma once
#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

class ContainsToInClauseRule : public Rule {
public:
	ContainsToInClauseRule();
	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;
};

} // namespace duckdb
