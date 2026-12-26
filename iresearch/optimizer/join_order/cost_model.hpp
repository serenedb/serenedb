//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/cost_model.hpp
//
//
//===----------------------------------------------------------------------===//
#pragma once

#include "iresearch/optimizer/join_order/join_node.hpp"
#include "iresearch/optimizer/join_order/cardinality_estimator.hpp"
#include "iresearch/optimizer/join_order/query_graph.hpp"

namespace duckdb {

class QueryGraphManager;

class CostModel {
public:
	explicit CostModel(QueryGraphManager &query_graph_manager, CardinalityEstimator &cardinality_estimator);

public:
	//! Compute cost of a join relation set
	double ComputeCost(DPJoinNode &left, DPJoinNode &right, JoinRelationSet &combination,
	                   const std::vector<std::reference_wrapper<NeighborInfo>> &possible_connections);
	CardinalityEstimator &GetCardinalityEstimator();

private:
	//! query graph storing relation manager information
	QueryGraphManager &query_graph_manager;
	CardinalityEstimator &cardinality_estimator;
};

} // namespace duckdb
