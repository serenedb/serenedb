//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/group_by_node.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_expression.hpp"
#include <set>
#include <vector>
#include "iresearch/common/projection_index.hpp"

namespace duckdb {

using GroupingSet = std::set<ProjectionIndex>;

class GroupByNode {
public:
	//! The total set of all group expressions
	std::vector<std::unique_ptr<ParsedExpression>> group_expressions;
	//! The different grouping sets as they map to the group expressions
	std::vector<GroupingSet> grouping_sets;

public:
	GroupByNode Copy() {
		GroupByNode node;
		node.group_expressions.reserve(group_expressions.size());
		for (auto &expr : group_expressions) {
			node.group_expressions.push_back(expr->Copy());
		}
		node.grouping_sets = grouping_sets;
		return node;
	}
};

} // namespace duckdb
