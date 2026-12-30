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
#include <absl/container/inlined_vector.h>
#include <absl/hash/hash.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/optimizer/join_order/relation_index.hpp"

namespace duckdb {

//! Set of relations, used in the join graph.
struct JoinRelationSet {
 public:
  explicit JoinRelationSet(std::span<const RelationIndex> relations);

 public:
  bool Empty() const { return count == 0; }
  std::span<const RelationIndex> AsSpan() const {
    return {relations.get(), count};
  }
  bool Contains(RelationIndex relation) const {
    return Bits(relation.index / 64) >> (relation.index % 64) & 1;
  }
  static bool IsSubset(const JoinRelationSet& super,
                       const JoinRelationSet& sub) {
    return IsSubsetOfUnion(super, super, sub);
  }
  //! Whether each relation of `sub` is in one of the two sets
  static bool IsSubsetOfUnion(const JoinRelationSet& left,
                              const JoinRelationSet& right,
                              const JoinRelationSet& sub);
  static bool Intersects(const JoinRelationSet& left,
                         const JoinRelationSet& right);

 public:
  std::unique_ptr<RelationIndex[]> relations;
  idx_t count;

 private:
  uint64_t Bits(size_t word) const {
    return word < _bits.size() ? _bits[word] : 0;
  }

  //! A bit for each relation, up to the last one of the set
  absl::InlinedVector<uint64_t, 2> _bits;
};

inline bool JoinRelationSet::IsSubsetOfUnion(const JoinRelationSet& left,
                                             const JoinRelationSet& right,
                                             const JoinRelationSet& sub) {
  for (size_t i = 0; i < sub._bits.size(); ++i) {
    if ((sub._bits[i] & ~(left.Bits(i) | right.Bits(i))) != 0) {
      return false;
    }
  }
  return true;
}

inline bool JoinRelationSet::Intersects(const JoinRelationSet& left,
                                        const JoinRelationSet& right) {
  for (size_t i = 0; i < left._bits.size(); ++i) {
    if ((left._bits[i] & right.Bits(i)) != 0) {
      return true;
    }
  }
  return false;
}

class JoinRelationSetManager {
 public:
  //! Get an empty JoinRelationSet
  JoinRelationSet& GetEmptyJoinRelationSet();
  //! Create or get a JoinRelationSet from a single node with the given index
  JoinRelationSet& GetJoinRelation(RelationIndex index);
  //! Create or get a JoinRelationSet from a set of relation bindings
  JoinRelationSet& GetJoinRelation(
    const irs::containers::FlatHashSet<RelationIndex>& bindings);
  //! Create or get a JoinRelationSet from a (sorted, duplicate-free!) list of
  //! relations
  JoinRelationSet& GetJoinRelation(std::span<const RelationIndex> relations);
  //! Union two sets of relations together and create a new relation set
  JoinRelationSet& Union(JoinRelationSet& left, JoinRelationSet& right);
  JoinRelationSet& Intersection(const JoinRelationSet& left,
                                const JoinRelationSet& right);

 private:
  RelationIndex* Scratch(idx_t size);

  struct ByRelations {
    using is_transparent = void;

    static std::span<const RelationIndex> Of(
      std::span<const RelationIndex> relations) {
      return relations;
    }
    static std::span<const RelationIndex> Of(
      const std::unique_ptr<JoinRelationSet>& set) {
      return set->AsSpan();
    }
    size_t operator()(const auto& set) const {
      const auto relations = Of(set);
      return absl::HashOf(
        std::string_view{reinterpret_cast<const char*>(relations.data()),
                         relations.size_bytes()});
    }
    bool operator()(const auto& left, const auto& right) const {
      return absl::c_equal(Of(left), Of(right));
    }
  };

  irs::containers::FlatHashSet<std::unique_ptr<JoinRelationSet>, ByRelations,
                               ByRelations>
    _sets;
  optional_ptr<JoinRelationSet> empty_relation_set;
  std::vector<RelationIndex> _sorted;
};

}  // namespace duckdb
