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

#include <span>
#include <string>

#include "iresearch/common/printer.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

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
  std::unique_ptr<RelationIndex[]> relations, idx_t count) {
  // now look it up in the tree
  std::reference_wrapper<JoinRelationTreeNode> info(root);
  for (idx_t i = 0; i < count; i++) {
    auto entry = info.get().children.find(relations[i]);
    if (entry == info.get().children.end()) {
      // node not found, create it
      auto insert_it = info.get().children.insert(
        std::make_pair(relations[i], std::make_unique<JoinRelationTreeNode>()));
      entry = insert_it.first;
    }
    // move to the next node
    info = *entry->second;
  }
  // now check if the JoinRelationSet has already been created
  if (!info.get().relation) {
    // if it hasn't we need to create it
    info.get().relation =
      std::make_unique<JoinRelationSet>(std::move(relations), count);
  }
  return *info.get().relation;
}

//! Create or get a JoinRelationSet from a single node with the given index
JoinRelationSet& JoinRelationSetManager::GetJoinRelation(RelationIndex index) {
  // create a sorted vector of the relations
  auto relations = std::make_unique<RelationIndex[]>(1);
  relations[0] = index;
  idx_t count = 1;
  return GetJoinRelation(std::move(relations), count);
}

JoinRelationSet& JoinRelationSetManager::GetEmptyJoinRelationSet() {
  if (!empty_relation_set) {
    const irs::containers::FlatHashSet<RelationIndex> empty_bindings = {};
    empty_relation_set = GetJoinRelation(empty_bindings);
  }
  return *empty_relation_set.get();
}

JoinRelationSet& JoinRelationSetManager::GetJoinRelation(
  const irs::containers::FlatHashSet<RelationIndex>& bindings) {
  // create a sorted vector of the relations
  std::unique_ptr<RelationIndex[]> relations =
    bindings.empty() ? nullptr
                     : std::make_unique<RelationIndex[]>(bindings.size());
  idx_t count = 0;
  for (auto& entry : bindings) {
    relations[count++] = entry;
  }
  absl::c_sort(std::span{relations.get(), count});
  return GetJoinRelation(std::move(relations), count);
}

JoinRelationSet& JoinRelationSetManager::Union(JoinRelationSet& left,
                                               JoinRelationSet& right) {
  auto relations = std::make_unique<RelationIndex[]>(left.count + right.count);
  idx_t count = 0;
  // move through the left and right relations, eliminating duplicates
  idx_t i = 0, j = 0;
  while (true) {
    if (i == left.count) {
      // exhausted left relation, add remaining of right relation
      for (; j < right.count; j++) {
        relations[count++] = right.relations[j];
      }
      break;
    } else if (j == right.count) {
      // exhausted right relation, add remaining of left
      for (; i < left.count; i++) {
        relations[count++] = left.relations[i];
      }
      break;
    } else if (left.relations[i] < right.relations[j]) {
      // left is smaller, progress left and add it to the set
      relations[count++] = left.relations[i];
      i++;
    } else if (left.relations[i] > right.relations[j]) {
      // right is smaller, progress right and add it to the set
      relations[count++] = right.relations[j];
      j++;
    } else {
      D_ASSERT(left.relations[i] == right.relations[j]);
      relations[count++] = left.relations[i];
      i++;
      j++;
    }
  }
  return GetJoinRelation(std::move(relations), count);
}

// JoinRelationSet *JoinRelationSetManager::Difference(JoinRelationSet *left,
// JoinRelationSet *right) { auto relations = unsafe_unique_array<idx_t>(new
// idx_t[left->count]); idx_t count = 0;
// // move through the left and right relations
// idx_t i = 0, j = 0;
// while (true) {
//   if (i == left->count) {
//     // exhausted left relation, we are done
//     break;
//   } else if (j == right->count) {
//     // exhausted right relation, add remaining of left
//     for (; i < left->count; i++) {
//       relations[count++] = left->relations[i];
//     }
//     break;
//   } else if (left->relations[i] == right->relations[j]) {
//     // equivalent, add nothing
//     i++;
//     j++;
//   } else if (left->relations[i] < right->relations[j]) {
//     // left is smaller, progress left and add it to the set
//     relations[count++] = left->relations[i];
//     i++;
//   } else {
//     // right is smaller, progress right
//     j++;
//   }
// }
// return GetJoinRelation(std::move(relations), count);
// }

}  // namespace duckdb
