//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/octet_length.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

class OctetLengthRule : public Rule {
public:
	explicit OctetLengthRule(ExpressionRewriter &rewriter);

	unique_ptr<Expression> Apply(LogicalOperator &op, vector<reference<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;
};

class EmptinessRule : public Rule {
public:
	explicit EmptinessRule(ExpressionRewriter &rewriter);

	unique_ptr<Expression> Apply(LogicalOperator &op, vector<reference<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;
};

} // namespace duckdb
