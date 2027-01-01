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

#include <absl/container/inlined_vector.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/optimizer/join_order/relation_index.hpp"

namespace duckdb {

//! Set of relations, used in the join graph.
struct JoinRelationSet {
 public:
  //! A bit for each relation, up to the last one: the last word is never zero
  using Bits = absl::InlinedVector<uint64_t, 2>;

  static constexpr size_t RELATIONS_PER_WORD = irs::BitsRequired<uint64_t>();

  explicit JoinRelationSet(const Bits& bits);

 public:
  bool Empty() const { return count == 0; }
  std::span<const RelationIndex> AsSpan() const {
    return {relations.get(), count};
  }
  const Bits& AsBits() const { return _bits; }
  uint64_t Word(size_t index) const {
    return index < _bits.size() ? _bits[index] : 0;
  }
  bool Contains(RelationIndex relation) const {
    return irs::CheckBit(Word(relation.index / RELATIONS_PER_WORD),
                         relation.index % RELATIONS_PER_WORD);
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
  //! In ascending order
  std::unique_ptr<RelationIndex[]> relations;
  idx_t count;

 private:
  Bits _bits;
};

// Both start at the last word, because the only bit of a set of one relation is
// there

inline bool JoinRelationSet::IsSubsetOfUnion(const JoinRelationSet& left,
                                             const JoinRelationSet& right,
                                             const JoinRelationSet& sub) {
  for (auto i = sub._bits.size(); i != 0; --i) {
    if ((sub._bits[i - 1] & ~(left.Word(i - 1) | right.Word(i - 1))) != 0) {
      return false;
    }
  }
  return true;
}

inline bool JoinRelationSet::Intersects(const JoinRelationSet& left,
                                        const JoinRelationSet& right) {
  for (auto i = std::min(left._bits.size(), right._bits.size()); i != 0; --i) {
    if ((left._bits[i - 1] & right._bits[i - 1]) != 0) {
      return true;
    }
  }
  return false;
}

//! Keeps each set once, so equal sets have one address
class JoinRelationSetManager {
 public:
  //! Create or get a JoinRelationSet from a single node with the given index
  JoinRelationSet& GetJoinRelation(RelationIndex index);
  //! Create or get a JoinRelationSet from relations in any order
  JoinRelationSet& GetJoinRelation(std::span<const RelationIndex> relations);
  JoinRelationSet& GetJoinRelation(
    const irs::containers::FlatHashSet<RelationIndex>& relations);
  //! Union two sets of relations together and create a new relation set
  JoinRelationSet& Union(const JoinRelationSet& left,
                         const JoinRelationSet& right);
  JoinRelationSet& Intersection(const JoinRelationSet& left,
                                const JoinRelationSet& right);
  //! The relations of `set` that aren't in `without`
  JoinRelationSet& Difference(const JoinRelationSet& set,
                              const JoinRelationSet& without);

 private:
  using Bits = JoinRelationSet::Bits;

  JoinRelationSet& GetSet(const Bits& bits);

  struct ByBits {
    using is_transparent = void;

    static const Bits& Of(const Bits& bits) { return bits; }
    static const Bits& Of(const std::unique_ptr<JoinRelationSet>& set) {
      return set->AsBits();
    }
    size_t operator()(const auto& set) const { return absl::HashOf(Of(set)); }
    bool operator()(const auto& left, const auto& right) const {
      return Of(left) == Of(right);
    }
  };

  irs::containers::FlatHashSet<std::unique_ptr<JoinRelationSet>, ByBits, ByBits>
    _sets;
};

}  // namespace duckdb
