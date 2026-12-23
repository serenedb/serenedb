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

#include <absl/algorithm/container.h>

namespace duckdb {

using GroupingSet = std::set<ProjectionIndex>;

class GroupByNode {
public:
	//! The total set of all group expressions
	std::vector<std::unique_ptr<ParsedExpression>> group_expressions;
	//! The different grouping sets as they map to the group expressions
	std::vector<GroupingSet> grouping_sets;

public:
	//! Whether each entry of a grouping set stands for one of the group expressions
	bool SetsNameGroups() const {
		return absl::c_all_of(grouping_sets, [&](const GroupingSet &set) {
			return set.empty() || *set.rbegin() < ProjectionIndex(group_expressions.size());
		});
	}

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
