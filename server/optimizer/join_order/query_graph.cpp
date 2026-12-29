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

#include "server/optimizer/join_order/query_graph.hpp"

#include <absl/functional/function_ref.h>

#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/printer.hpp"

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
    auto [entry, inserted] = info->children.try_emplace(left.relations[i]);
    if (inserted) {
      entry->second = std::make_unique<QueryEdge>();
    }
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
  absl::FunctionRef<bool(NeighborInfo&)> callback) const {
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
  absl::FunctionRef<bool(NeighborInfo&)> callback) const {
  for (idx_t j = 0; j < node.count; j++) {
    auto iter = root.children.find(node.relations[j]);
    if (iter != root.children.end()) {
      std::reference_wrapper<QueryEdge> new_info = *iter->second;
      EnumerateNeighborsDFS(node, new_info, j + 1, callback);
    }
  }
}

std::vector<RelationIndex> QueryGraphEdges::GetNeighbors(
  JoinRelationSet& node, const irs::DynamicBitset& exclusion_set) const {
  std::vector<RelationIndex> neighbors;
  EnumerateNeighbors(node, [&](NeighborInfo& info) -> bool {
    const auto relation = info.neighbor->relations[0];
    if (!exclusion_set.test(relation.index)) {
      neighbors.push_back(relation);
    }
    return false;
  });
  irs::containers::SortUnique(neighbors);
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
