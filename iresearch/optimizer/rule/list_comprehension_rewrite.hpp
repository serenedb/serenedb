//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/list_comprehension_rewrite.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

//! Rewrites list comprehensions that use struct_pack for filter/result into list_filter + list_apply
class ListComprehensionRewriteRule : public Rule {
public:
	explicit ListComprehensionRewriteRule(ExpressionRewriter &rewriter);

	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings, bool &fixed_point,
	                             bool is_root) override;
};

} // namespace duckdb
