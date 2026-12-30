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

#include <absl/algorithm/container.h>

#include <functional>
#include <memory>
#include <vector>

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
  const auto first_relation = right.relations[0];
  auto known =
    absl::c_find_if(info->neighbors, [&](const QueryEdge::Neighbor& neighbor) {
      return neighbor.first_relation == first_relation &&
             neighbor.info->neighbor == right &&
             neighbor.info->join_operator == join_operator &&
             neighbor.info->generated_cross_product == generated_cross_product;
    });
  if (known == info->neighbors.end()) {
    known = info->neighbors.insert(
      known,
      {first_relation, std::make_unique<NeighborInfo>(
                         &right, join_operator, generated_cross_product)});
  }
  if (predicate) {
    known->info->predicates.push_back(*predicate);
  }
}

std::vector<RelationIndex> QueryGraphEdges::GetNeighbors(
  JoinRelationSet& node, const irs::DynamicBitset& exclusion_set) const {
  std::vector<RelationIndex> neighbors;
  EnumerateNeighbors(node, [&](const QueryEdge::Neighbor& neighbor) {
    if (!exclusion_set.test(neighbor.first_relation.index)) {
      neighbors.push_back(neighbor.first_relation);
    }
  });
  irs::containers::SortUnique(neighbors);
  return neighbors;
}

const std::vector<std::reference_wrapper<NeighborInfo>>
QueryGraphEdges::GetConnections(JoinRelationSet& node,
                                JoinRelationSet& other) const {
  std::vector<std::reference_wrapper<NeighborInfo>> connections;
  EnumerateNeighbors(node, [&](const QueryEdge::Neighbor& neighbor) {
    if (other.Contains(neighbor.first_relation) &&
        JoinRelationSet::IsSubset(other, *neighbor.info->neighbor)) {
      connections.push_back(*neighbor.info);
    }
  });
  return connections;
}

}  // namespace duckdb
