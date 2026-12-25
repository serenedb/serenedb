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
	PredicateFactoringRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;
};

} // namespace duckdb
