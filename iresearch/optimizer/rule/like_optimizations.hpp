//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/like_optimizations.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"
#include "iresearch/function/scalar/string_functions.hpp"

namespace duckdb {

enum class PatternMatchType : uint8_t { LIKE, GLOB };

// The Like Optimization rule rewrites LIKE to optimized scalar functions (e.g.: prefix, suffix, and contains)
class LikeOptimizationRule : public Rule {
public:
	explicit LikeOptimizationRule(ExpressionRewriter &rewriter);

	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;

	std::unique_ptr<Expression> ApplyRule(BoundFunctionExpression &expr, const Identifier &function_name, std::string pattern,
	                                 bool is_not_like, PatternMatchType match_type) const;
};

} // namespace duckdb
