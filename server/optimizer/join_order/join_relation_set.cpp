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

#include "iresearch/utils/containers/find_or_make.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace duckdb {
namespace {

void Add(JoinRelationSet::Bits& bits, RelationIndex relation) {
  SDB_ASSERT(relation.IsValid());
  const auto word = relation.index / JoinRelationSet::RELATIONS_PER_WORD;
  if (word >= bits.size()) {
    bits.resize(word + 1);
  }
  irs::SetBit(bits[word], relation.index % JoinRelationSet::RELATIONS_PER_WORD);
}

JoinRelationSet::Bits BitsOf(const auto& relations) {
  JoinRelationSet::Bits bits;
  for (const RelationIndex relation : relations) {
    Add(bits, relation);
  }
  return bits;
}

void RemoveLastZeros(JoinRelationSet::Bits& bits) {
  while (!bits.empty() && bits.back() == 0) {
    bits.pop_back();
  }
}

}  // namespace

JoinRelationSet::JoinRelationSet(const Bits& bits)
  : count(irs::CountBits(bits.data(), bits.size())), _bits(bits) {
  SDB_ASSERT(bits.empty() || bits.back() != 0);
  relations = std::make_unique_for_overwrite<RelationIndex[]>(count);
  auto* next = relations.get();
  for (size_t i = 0; i < bits.size(); ++i) {
    irs::ForEachSetBit(bits[i], [&](uint32_t bit) {
      *next++ = RelationIndex(i * RELATIONS_PER_WORD + bit);
    });
  }
}

JoinRelationSet& JoinRelationSetManager::GetSet(const Bits& bits) {
  return **irs::containers::FindOrMake(
    _sets, bits, [&] { return std::make_unique<JoinRelationSet>(bits); });
}

JoinRelationSet& JoinRelationSetManager::GetJoinRelation(RelationIndex index) {
  Bits bits;
  Add(bits, index);
  return GetSet(bits);
}

JoinRelationSet& JoinRelationSetManager::GetJoinRelation(
  std::span<const RelationIndex> relations) {
  return GetSet(BitsOf(relations));
}

JoinRelationSet& JoinRelationSetManager::GetJoinRelation(
  const irs::containers::FlatHashSet<RelationIndex>& relations) {
  return GetSet(BitsOf(relations));
}

JoinRelationSet& JoinRelationSetManager::Union(const JoinRelationSet& left,
                                               const JoinRelationSet& right) {
  const bool is_left_longer = left.AsBits().size() > right.AsBits().size();
  auto bits = is_left_longer ? left.AsBits() : right.AsBits();
  const auto& shorter = is_left_longer ? right.AsBits() : left.AsBits();
  for (size_t i = 0; i < shorter.size(); ++i) {
    bits[i] |= shorter[i];
  }
  return GetSet(bits);
}

JoinRelationSet& JoinRelationSetManager::Intersection(
  const JoinRelationSet& left, const JoinRelationSet& right) {
  auto bits = left.AsBits();
  for (size_t i = 0; i < bits.size(); ++i) {
    bits[i] &= right.Word(i);
  }
  RemoveLastZeros(bits);
  return GetSet(bits);
}

JoinRelationSet& JoinRelationSetManager::Difference(
  const JoinRelationSet& set, const JoinRelationSet& without) {
  auto bits = set.AsBits();
  for (size_t i = 0; i < bits.size(); ++i) {
    bits[i] &= ~without.Word(i);
  }
  RemoveLastZeros(bits);
  return GetSet(bits);
}

}  // namespace duckdb
