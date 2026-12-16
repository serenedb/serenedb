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

class EmptinessRule : public Rule {
public:
	explicit EmptinessRule(ExpressionRewriter &rewriter);

	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings,
	                                  bool &changes_made, bool is_root) override;
};

} // namespace duckdb
