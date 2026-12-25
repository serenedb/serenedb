//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/predicate_factoring.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

//! The Predicate Factoring rule extracts predicates on a common column from disjunctive or conjunctive clauses
class PredicateFactoringRule : public Rule {
public:
	explicit PredicateFactoringRule(ExpressionRewriter &rewriter);

	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;
};

} // namespace duckdb
