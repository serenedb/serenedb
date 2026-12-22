//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/bound_query_node.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/table_index.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/parser/query_node.hpp"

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
