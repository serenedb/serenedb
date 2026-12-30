////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include <cstddef>
#include <functional>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/bitset.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/optimizer/join_order/join_node.hpp"
#include "server/optimizer/join_order/join_relation_set.hpp"
#include "server/optimizer/join_order/relation_manager.hpp"
#include "server/planner/column_binding.hpp"

namespace duckdb {

class JoinPredicate;
struct JoinOrderOperator;

struct NeighborInfo {
 public:
  NeighborInfo(optional_ptr<JoinRelationSet> neighbor,
               optional_ptr<JoinOrderOperator> join_operator,
               bool generated_cross_product)
    : neighbor(neighbor),
      join_operator(join_operator),
      generated_cross_product(generated_cross_product) {}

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
    struct Neighbor {
      RelationIndex first_relation;
      std::unique_ptr<NeighborInfo> info;
    };

    std::vector<Neighbor> neighbors;
    irs::containers::NodeHashMap<RelationIndex, QueryEdge> children;
  };

 public:
  //! Returns a connection if there is an edge that connects these two sets, or
  //! nullptr otherwise
  const std::vector<std::reference_wrapper<NeighborInfo>> GetConnections(
    JoinRelationSet& node, JoinRelationSet& other) const;
  //! Enumerate the neighbors of a specific node that do not belong to any of
  //! the exclusion_set. Note that if a neighbor has multiple nodes, this
  //! function will return the lowest entry in that set.
  std::vector<RelationIndex> GetNeighbors(
    JoinRelationSet& node, const irs::DynamicBitset& exclusion_set) const;

  //! Enumerate all neighbors of a given JoinRelationSet node
  template<typename F>
  void EnumerateNeighbors(const JoinRelationSet& node, const F& visit) const {
    EnumerateNeighbors(node.AsSpan(), root, visit);
  }
  //! Create an edge in the edge_set
  void CreateEdge(JoinRelationSet& left, JoinRelationSet& right,
                  optional_ptr<JoinPredicate> predicate,
                  optional_ptr<JoinOrderOperator> join_operator = nullptr,
                  bool generated_cross_product = false);

 private:
  //! Get the QueryEdge of a specific node
  optional_ptr<QueryEdge> GetQueryEdge(JoinRelationSet& left);

  template<typename F>
  static void EnumerateNeighbors(std::span<const RelationIndex> relations,
                                 const QueryEdge& edge, const F& visit) {
    for (size_t i = 0; i < relations.size(); ++i) {
      const auto child = edge.children.find(relations[i]);
      if (child == edge.children.end()) {
        continue;
      }
      absl::c_for_each(child->second.neighbors, visit);
      EnumerateNeighbors(relations.subspan(i + 1), child->second, visit);
    }
  }

 private:
  QueryEdge root;
};

}  // namespace duckdb
