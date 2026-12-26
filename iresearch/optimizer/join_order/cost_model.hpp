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

#include "iresearch/optimizer/join_order/cardinality_estimator.hpp"
#include "iresearch/optimizer/join_order/join_node.hpp"
#include "iresearch/optimizer/join_order/query_graph.hpp"

namespace duckdb {

class QueryGraphManager;

class CostModel {
 public:
  explicit CostModel(QueryGraphManager& query_graph_manager,
                     CardinalityEstimator& cardinality_estimator);

 public:
  //! Compute cost of a join relation set
  double ComputeCost(DPJoinNode& left, DPJoinNode& right,
                     JoinRelationSet& combination,
                     const std::vector<std::reference_wrapper<NeighborInfo>>&
                       possible_connections);
  CardinalityEstimator& GetCardinalityEstimator();

 private:
  //! query graph storing relation manager information
  QueryGraphManager& query_graph_manager;
  CardinalityEstimator& cardinality_estimator;
};

}  // namespace duckdb
