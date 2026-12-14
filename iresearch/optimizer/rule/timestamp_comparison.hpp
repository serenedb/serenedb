//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/timestamp_comparison.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"
#include "iresearch/function/scalar/string_functions.hpp"

namespace duckdb {

class TimeStampComparison : public Rule {
public:
	explicit TimeStampComparison(ExpressionRewriter &rewriter);

	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;

	std::unique_ptr<Expression> ApplyRule(BoundFunctionExpression *expr, ScalarFunction function, std::string pattern,
	                                 bool is_not_like);

private:
	ClientContext &context;
};

} // namespace duckdb
