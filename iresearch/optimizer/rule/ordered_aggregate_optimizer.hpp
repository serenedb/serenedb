////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/optimizer/rule.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/parser/group_by_node.hpp"

namespace duckdb {

class OrderedAggregateOptimizer : public Rule {
public:
	explicit OrderedAggregateOptimizer(ExpressionRewriter &rewriter);

	static std::unique_ptr<Expression> Apply(ClientContext &context, BoundAggregateExpression &aggr,
	                                    std::vector<std::unique_ptr<Expression>> &groups,
	                                    optional_ptr<std::vector<GroupingSet>> grouping_sets, bool &changes_made);
	std::unique_ptr<Expression> Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;
};

} // namespace duckdb
