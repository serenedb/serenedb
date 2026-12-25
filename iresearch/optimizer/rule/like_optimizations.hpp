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
	LikeOptimizationRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;

	static std::unique_ptr<Expression> ApplyRule(ClientContext &context, BoundFunctionExpression &expr,
	                                             const Identifier &function_name, std::string pattern, bool is_not_like,
	                                             PatternMatchType match_type);
};

} // namespace duckdb
