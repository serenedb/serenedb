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

#include "server/optimizer/join_order/join_relation_set.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/utils/containers/find_or_make.hpp"

namespace duckdb {

JoinRelationSet::JoinRelationSet(std::span<const RelationIndex> relations)
  : relations(
      std::make_unique_for_overwrite<RelationIndex[]>(relations.size())),
    count(relations.size()) {
  absl::c_copy(relations, this->relations.get());
}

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
  return **irs::containers::FindOrMake(_sets, relations, [&] {
    return std::make_unique<JoinRelationSet>(relations);
  });
}

//! Create or get a JoinRelationSet from a single node with the given index
JoinRelationSet& JoinRelationSetManager::GetJoinRelation(RelationIndex index) {
  return GetJoinRelation(std::span<const RelationIndex>{&index, 1});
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
  _sorted.assign(bindings.begin(), bindings.end());
  absl::c_sort(_sorted);
  return GetJoinRelation(_sorted);
}

RelationIndex* JoinRelationSetManager::Scratch(idx_t size) {
  if (_sorted.size() < size) {
    _sorted.resize(size);
  }
  return _sorted.data();
}

JoinRelationSet& JoinRelationSetManager::Union(JoinRelationSet& left,
                                               JoinRelationSet& right) {
  auto* begin = Scratch(left.count + right.count);
  auto* end = absl::c_set_union(left.AsSpan(), right.AsSpan(), begin);
  return GetJoinRelation(std::span<const RelationIndex>{begin, end});
}

JoinRelationSet& JoinRelationSetManager::Intersection(
  const JoinRelationSet& left, const JoinRelationSet& right) {
  auto* begin = Scratch(std::min(left.count, right.count));
  auto* end = absl::c_set_intersection(left.AsSpan(), right.AsSpan(), begin);
  return GetJoinRelation(std::span<const RelationIndex>{begin, end});
}

}  // namespace duckdb
