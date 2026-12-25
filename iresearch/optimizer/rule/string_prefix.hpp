//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/string_prefix.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

// This rule rewrites equality comparisons on extracted string prefixes into prefix comparisons,
// which can be pushed into the scan as range filters.
class StringPrefixRule : public Rule {
public:
	StringPrefixRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;
};

//! Rewrite instr(string, constant) = 1 into prefix(string, constant).
class InstrPrefixRule : public Rule {
public:
	InstrPrefixRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;
};

} // namespace duckdb
