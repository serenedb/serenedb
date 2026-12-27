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

#pragma once

#include <memory>
#include <span>
#include <vector>

#include "iresearch/common/common.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/optimizer/join_order/relation_index.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

//! Set of relations, used in the join graph.
struct JoinRelationSet {
 public:
  JoinRelationSet(std::unique_ptr<RelationIndex[]> relations, idx_t count);

 public:
  bool Empty() const;
  static bool IsSubset(const JoinRelationSet& super,
                       const JoinRelationSet& sub);
  static bool Intersects(const JoinRelationSet& left,
                         const JoinRelationSet& right);

 public:
  std::unique_ptr<RelationIndex[]> relations;
  idx_t count;
};

//! The JoinRelationTree is a structure holding all the created JoinRelationSet
//! objects and allowing fast lookup on to them
class JoinRelationSetManager {
 public:
  //! Contains a node with a JoinRelationSet and child relations
  // FIXME: this structure is inefficient, could use a bitmap for lookup instead
  // (todo: profile)
  struct JoinRelationTreeNode {
    std::unique_ptr<JoinRelationSet> relation;
    irs::containers::FlatHashMap<RelationIndex,
                                 std::unique_ptr<JoinRelationTreeNode>>
      children;
  };

 public:
  //! Get an empty JoinRelationSet
  JoinRelationSet& GetEmptyJoinRelationSet();
  //! Create or get a JoinRelationSet from a single node with the given index
  JoinRelationSet& GetJoinRelation(RelationIndex index);
  //! Create or get a JoinRelationSet from a set of relation bindings
  JoinRelationSet& GetJoinRelation(
    const irs::containers::NodeHashSet<RelationIndex>& bindings);
  //! Create or get a JoinRelationSet from a (sorted, duplicate-free!) list of
  //! relations
  JoinRelationSet& GetJoinRelation(std::span<const RelationIndex> relations);
  //! Union two sets of relations together and create a new relation set
  JoinRelationSet& Union(JoinRelationSet& left, JoinRelationSet& right);

 private:
  JoinRelationTreeNode root;
  optional_ptr<JoinRelationSet> empty_relation_set;
  std::vector<RelationIndex> _sorted;
};

}  // namespace duckdb
