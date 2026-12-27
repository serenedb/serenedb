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

#include "iresearch/optimizer/join_order/join_relation_set.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <utility>

namespace duckdb {

using JoinRelationTreeNode = JoinRelationSetManager::JoinRelationTreeNode;

JoinRelationSet::JoinRelationSet(std::unique_ptr<RelationIndex[]> relations,
                                 idx_t count)
  : relations(std::move(relations)), count(count) {}

// LCOV_EXCL_STOP

bool JoinRelationSet::Empty() const { return count == 0; }

//! Returns true if sub is a subset of super
bool JoinRelationSet::IsSubset(const JoinRelationSet& super,
                               const JoinRelationSet& sub) {
  D_ASSERT(sub.count > 0);
  if (sub.count > super.count) {
    return false;
  }
  idx_t j = 0;
  for (idx_t i = 0; i < super.count; i++) {
    if (sub.relations[j] == super.relations[i]) {
      j++;
      if (j == sub.count) {
        return true;
      }
    }
  }
  return false;
}

bool JoinRelationSet::Intersects(const JoinRelationSet& left,
                                 const JoinRelationSet& right) {
  idx_t left_idx = 0;
  idx_t right_idx = 0;
  while (left_idx < left.count && right_idx < right.count) {
    if (left.relations[left_idx] == right.relations[right_idx]) {
      return true;
    }
    if (left.relations[left_idx] < right.relations[right_idx]) {
      left_idx++;
    } else {
      right_idx++;
    }
  }
  return false;
}

JoinRelationSet& JoinRelationSetManager::GetJoinRelation(
  std::span<const RelationIndex> relations) {
  auto* node = &root;
  for (const auto relation : relations) {
    auto& child = node->children[relation];
    if (!child) {
      child = std::make_unique<JoinRelationTreeNode>();
    }
    node = child.get();
  }
  if (!node->relation) {
    auto owned =
      std::make_unique_for_overwrite<RelationIndex[]>(relations.size());
    absl::c_copy(relations, owned.get());
    node->relation =
      std::make_unique<JoinRelationSet>(std::move(owned), relations.size());
  }
  return *node->relation;
}

//! Create or get a JoinRelationSet from a single node with the given index
JoinRelationSet& JoinRelationSetManager::GetJoinRelation(RelationIndex index) {
  return GetJoinRelation(std::span<const RelationIndex>{&index, 1});
}

JoinRelationSet& JoinRelationSetManager::GetEmptyJoinRelationSet() {
  if (!empty_relation_set) {
    const irs::containers::NodeHashSet<RelationIndex> empty_bindings = {};
    empty_relation_set = GetJoinRelation(empty_bindings);
  }
  return *empty_relation_set.get();
}

JoinRelationSet& JoinRelationSetManager::GetJoinRelation(
  const irs::containers::NodeHashSet<RelationIndex>& bindings) {
  _sorted.assign(bindings.begin(), bindings.end());
  absl::c_sort(_sorted);
  return GetJoinRelation(_sorted);
}

JoinRelationSet& JoinRelationSetManager::Union(JoinRelationSet& left,
                                               JoinRelationSet& right) {
  _sorted.clear();
  absl::c_set_union(std::span{left.relations.get(), left.count},
                    std::span{right.relations.get(), right.count},
                    std::back_inserter(_sorted));
  return GetJoinRelation(_sorted);
}

}  // namespace duckdb
