//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/distributivity.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"
#include "iresearch/parser/expression_map.hpp"

namespace duckdb {

// (X AND B) OR (X AND C) OR (X AND D) = X AND (B OR C OR D)
class DistributivityRule : public Rule {
public:
	DistributivityRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;

private:
	static idx_t AddExpressionSet(Expression &expr, hashed_expression_set_t<Expression> &set, bool merge_volatile);
	static std::unique_ptr<Expression> ExtractExpression(BoundConjunctionExpression &conj, idx_t idx,
	                                                     const Expression &expr);
};

} // namespace duckdb
