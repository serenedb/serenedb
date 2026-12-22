//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/bound_query_node.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/planner/table_index.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/result_modifier.hpp"
#include "server/parser/query_node.hpp"

namespace duckdb {

//! Bound equivalent of QueryNode
class BoundQueryNode {
public:
	virtual ~BoundQueryNode() = default;

	//! The result modifiers that should be applied to this query node
	std::vector<std::unique_ptr<BoundResultModifier>> modifiers;

	//! The names returned by this QueryNode.
	std::vector<Identifier> names;
	//! The types returned by this QueryNode.
	std::vector<LogicalType> types;

public:
	virtual TableIndex GetRootIndex() = 0;
};

} // namespace duckdb
