//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/ordered_aggregate_optimizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/optimizer/rule.hpp"
#include "server/parser/expression_map.hpp"
#include "server/parser/group_by_node.hpp"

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
