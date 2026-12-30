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
    count(relations.size()),
    _bits(relations.empty() ? 0 : relations.back().index / 64 + 1) {
  absl::c_copy(relations, this->relations.get());
  for (const auto relation : relations) {
    _bits[relation.index / 64] |= uint64_t{1} << (relation.index % 64);
  }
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
