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

#include <functional>
#include <span>

#include "iresearch/common/reference_map.hpp"
#include "iresearch/optimizer/join_order/cardinality_estimator.hpp"
#include "iresearch/optimizer/join_order/cost_model.hpp"
#include "iresearch/optimizer/join_order/join_node.hpp"
#include "iresearch/optimizer/join_order/join_relation_set.hpp"
#include "iresearch/optimizer/join_order/query_graph.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

class QueryGraphManager;

class PlanEnumerator {
 public:
  explicit PlanEnumerator(QueryGraphManager& query_graph_manager,
                          CostModel& cost_model,
                          const QueryGraphEdges& query_graph);

 public:
  //! Perform the join order solving
  bool SolveJoinOrder();
  void InitLeafPlans();

  const reference_map_t<JoinRelationSet, std::unique_ptr<DPJoinNode>>&
  GetPlans() const;

 private:
  std::unique_ptr<DPJoinNode> CreateJoinTree(
    JoinRelationSet& set,
    std::span<const std::reference_wrapper<NeighborInfo>> possible_connections,
    DPJoinNode& left, DPJoinNode& right);

  //! Emit a pair as a potential join candidate. Returns the best plan found for
  //! the (left, right) connection (either the newly created plan, or an
  //! existing plan). Returns nullptr if the partition violates a non-inner
  //! join's semantic input sides.
  optional_ptr<DPJoinNode> EmitPair(
    JoinRelationSet& left, JoinRelationSet& right,
    std::span<const std::reference_wrapper<NeighborInfo>> info);
  //! Tries to emit a potential join candidate pair. Returns false if too many
  //! pairs have already been emitted, cancelling the dynamic programming step.
  bool TryEmitPair(JoinRelationSet& left, JoinRelationSet& right,
                   std::span<const std::reference_wrapper<NeighborInfo>> info);
  const std::vector<std::reference_wrapper<NeighborInfo>>& GetConnections(
    JoinRelationSet& left, JoinRelationSet& right);
  const std::vector<std::reference_wrapper<JoinRelationSet>>&
  GetAllNeighborRelationSets(std::vector<RelationIndex> neighbors);

  bool EnumerateCmpRecursive(
    JoinRelationSet& left, JoinRelationSet& right,
    irs::containers::NodeHashSet<RelationIndex>& exclusion_set);
  //! Emit a relation set node
  bool EmitCSG(JoinRelationSet& node);
  //! Enumerate the possible connected subgraphs that can be joined together in
  //! the join graph
  bool EnumerateCSGRecursive(
    JoinRelationSet& node,
    irs::containers::NodeHashSet<RelationIndex>& exclusion_set);
  //! Solve the join order exactly using dynamic programming. Returns true if it
  //! was completed successfully (i.e. did not time-out)
  bool SolveJoinOrderExactly();
  //! Solve the join order approximately using a greedy algorithm
  bool SolveJoinOrderApproximately();
  bool PlanUsesCrossProduct(const DPJoinNode& node) const;
  bool HasCompletePlan() const;
  bool ActivateRequiredCrossProducts();

 private:
  //! The set of edges used in the join optimizer
  const QueryGraphEdges& query_graph;
  //! The total amount of join pairs that have been considered
  idx_t pairs = 0;
  //! Grant access to the set manager and the relation manager
  QueryGraphManager& query_graph_manager;
  //! Cost model to evaluate cost of joins
  CostModel& cost_model;
  //! A map to store the optimal join plan found for a specific JoinRelationSet*
  reference_map_t<JoinRelationSet, std::unique_ptr<DPJoinNode>> plans;
  reference_map_t<
    JoinRelationSet,
    reference_map_t<JoinRelationSet,
                    std::vector<std::reference_wrapper<NeighborInfo>>>>
    connection_cache;
  irs::containers::NodeHashMap<
    idx_t, std::vector<std::reference_wrapper<JoinRelationSet>>>
    neighbor_set_cache;

  irs::containers::NodeHashSet<std::string> join_nodes_in_full_plan;
};

}  // namespace duckdb
