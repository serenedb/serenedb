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

#include "iresearch/optimizer/join_order/query_graph.hpp"

#include "iresearch/common/assert.hpp"
#include "iresearch/common/printer.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

using QueryEdge = QueryGraphEdges::QueryEdge;

NeighborInfo::NeighborInfo(optional_ptr<JoinRelationSet> neighbor,
                           optional_ptr<JoinOrderOperator> join_operator,
                           bool generated_cross_product)
  : neighbor(neighbor),
    join_operator(join_operator),
    generated_cross_product(generated_cross_product) {}

// LCOV_EXCL_STOP

optional_ptr<QueryEdge> QueryGraphEdges::GetQueryEdge(JoinRelationSet& left) {
  D_ASSERT(left.count > 0);
  // find the EdgeInfo corresponding to the left set
  optional_ptr<QueryEdge> info(&root);
  for (idx_t i = 0; i < left.count; i++) {
    auto entry = info.get()->children.find(left.relations[i]);
    if (entry == info.get()->children.end()) {
      // node not found, create it
      auto insert_it = info.get()->children.insert(
        std::make_pair(left.relations[i], std::make_unique<QueryEdge>()));
      entry = insert_it.first;
    }
    // move to the next node
    info = entry->second;
  }
  return info;
}

void QueryGraphEdges::CreateEdge(JoinRelationSet& left, JoinRelationSet& right,
                                 optional_ptr<JoinPredicate> predicate,
                                 optional_ptr<JoinOrderOperator> join_operator,
                                 bool generated_cross_product) {
  D_ASSERT(left.count > 0 && right.count > 0);
  // find the EdgeInfo corresponding to the left set
  auto info = GetQueryEdge(left);
  // now insert the edge to the right relation, if it does not exist
  for (idx_t i = 0; i < info->neighbors.size(); i++) {
    if (info->neighbors[i]->neighbor == right &&
        info->neighbors[i]->join_operator == join_operator &&
        info->neighbors[i]->generated_cross_product ==
          generated_cross_product) {
      if (predicate) {
        // neighbor already exists, just add the predicate if we have one
        info->neighbors[i]->predicates.push_back(*predicate);
      }
      return;
    }
  }
  // neighbor does not exist, create it
  auto n = std::make_unique<NeighborInfo>(&right, join_operator,
                                          generated_cross_product);
  if (info && predicate) {
    n->predicates.push_back(*predicate);
  }
  info->neighbors.push_back(std::move(n));
}

void QueryGraphEdges::EnumerateNeighborsDFS(
  JoinRelationSet& node, std::reference_wrapper<QueryEdge> info, idx_t index,
  const std::function<bool(NeighborInfo&)>& callback) const {
  for (auto& neighbor : info.get().neighbors) {
    if (callback(*neighbor)) {
      return;
    }
  }

  for (idx_t node_index = index; node_index < node.count; ++node_index) {
    auto iter = info.get().children.find(node.relations[node_index]);
    if (iter != info.get().children.end()) {
      std::reference_wrapper<QueryEdge> new_info = *iter->second;
      EnumerateNeighborsDFS(node, new_info, node_index + 1, callback);
    }
  }
}

void QueryGraphEdges::EnumerateNeighbors(
  JoinRelationSet& node,
  const std::function<bool(NeighborInfo&)>& callback) const {
  for (idx_t j = 0; j < node.count; j++) {
    auto iter = root.children.find(node.relations[j]);
    if (iter != root.children.end()) {
      std::reference_wrapper<QueryEdge> new_info = *iter->second;
      EnumerateNeighborsDFS(node, new_info, j + 1, callback);
    }
  }
}

//! Returns true if a JoinRelationSet is banned by the list of exclusion_set,
//! false otherwise
static bool JoinRelationSetIsExcluded(
  optional_ptr<JoinRelationSet> node,
  irs::containers::FlatHashSet<RelationIndex>& exclusion_set) {
  return exclusion_set.find(node->relations[0]) != exclusion_set.end();
}

const std::vector<RelationIndex> QueryGraphEdges::GetNeighbors(
  JoinRelationSet& node,
  irs::containers::FlatHashSet<RelationIndex>& exclusion_set) const {
  irs::containers::FlatHashSet<RelationIndex> result;
  EnumerateNeighbors(node, [&](NeighborInfo& info) -> bool {
    if (!JoinRelationSetIsExcluded(info.neighbor, exclusion_set)) {
      // add the smallest node of the neighbor to the set
      result.insert(info.neighbor->relations[0]);
    }
    return false;
  });
  std::vector<RelationIndex> neighbors;
  neighbors.insert(neighbors.end(), result.begin(), result.end());
  return neighbors;
}

const std::vector<std::reference_wrapper<NeighborInfo>>
QueryGraphEdges::GetConnections(JoinRelationSet& node,
                                JoinRelationSet& other) const {
  std::vector<std::reference_wrapper<NeighborInfo>> connections;
  EnumerateNeighbors(node, [&](NeighborInfo& info) -> bool {
    if (JoinRelationSet::IsSubset(other, *info.neighbor)) {
      connections.push_back(info);
    }
    return false;
  });
  return connections;
}

}  // namespace duckdb
