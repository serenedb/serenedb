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
#include <utility>
#include <vector>

#include "iresearch/common/common.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/optimizer/join_order/join_node.hpp"
#include "iresearch/optimizer/join_order/join_relation_set.hpp"
#include "iresearch/optimizer/join_order/relation_manager.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

class JoinPredicate;
struct JoinOrderOperator;

struct NeighborInfo {
 public:
  NeighborInfo(optional_ptr<JoinRelationSet> neighbor,
               optional_ptr<JoinOrderOperator> join_operator,
               bool generated_cross_product);

 public:
  optional_ptr<JoinRelationSet> neighbor;
  optional_ptr<JoinOrderOperator> join_operator;
  bool generated_cross_product;
  std::vector<std::reference_wrapper<JoinPredicate>> predicates;
};

//! The QueryGraph contains edges between relations and allows edges to be
//! created/queried
class QueryGraphEdges {
 public:
  //! Contains a node with info about neighboring relations and child edge infos
  struct QueryEdge {
    std::vector<std::unique_ptr<NeighborInfo>> neighbors;
    irs::containers::NodeHashMap<RelationIndex, std::unique_ptr<QueryEdge>>
      children;
  };

 public:
  //! Returns a connection if there is an edge that connects these two sets, or
  //! nullptr otherwise
  const std::vector<std::reference_wrapper<NeighborInfo>> GetConnections(
    JoinRelationSet& node, JoinRelationSet& other) const;
  //! Enumerate the neighbors of a specific node that do not belong to any of
  //! the exclusion_set. Note that if a neighbor has multiple nodes, this
  //! function will return the lowest entry in that set.
  const std::vector<RelationIndex> GetNeighbors(
    JoinRelationSet& node,
    irs::containers::NodeHashSet<RelationIndex>& exclusion_set) const;

  //! Enumerate all neighbors of a given JoinRelationSet node
  void EnumerateNeighbors(
    JoinRelationSet& node,
    const std::function<bool(NeighborInfo&)>& callback) const;
  //! Create an edge in the edge_set
  void CreateEdge(JoinRelationSet& left, JoinRelationSet& right,
                  optional_ptr<JoinPredicate> predicate,
                  optional_ptr<JoinOrderOperator> join_operator = nullptr,
                  bool generated_cross_product = false);

 private:
  //! Get the QueryEdge of a specific node
  optional_ptr<QueryEdge> GetQueryEdge(JoinRelationSet& left);

  void EnumerateNeighborsDFS(
    JoinRelationSet& node, std::reference_wrapper<QueryEdge> info, idx_t index,
    const std::function<bool(NeighborInfo&)>& callback) const;

 private:
  QueryEdge root;
};

}  // namespace duckdb
