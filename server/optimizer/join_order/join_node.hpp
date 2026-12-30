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

#include <functional>
#include <vector>

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/optimizer/join_order/join_relation_set.hpp"

namespace duckdb {

class JoinPredicate;
struct JoinOrderOperator;

class DPJoinNode {
 public:
  //! Create an intermediate node in the join tree. base_cardinality =
  //! estimated_props.cardinality
  DPJoinNode(JoinRelationSet& set,
             optional_ptr<JoinOrderOperator> join_operator,
             std::vector<std::reference_wrapper<JoinPredicate>> predicates,
             bool generated_cross_product, JoinRelationSet& left,
             JoinRelationSet& right, double cost);
  //! Create a leaf node in the join tree
  //! set cost to 0 for leaf nodes
  //! cost will be the cost to *produce* an intermediate table
  explicit DPJoinNode(JoinRelationSet& set);

 public:
  //! Represents a node in the join plan
  JoinRelationSet& set;
  //! The original operator occurrence selected for this node, if any.
  optional_ptr<JoinOrderOperator> join_operator;
  //! Independently movable predicates selected for this node.
  std::vector<std::reference_wrapper<JoinPredicate>> predicates;
  bool generated_cross_product;
  bool is_leaf;
  //! left and right plans
  JoinRelationSet& left_set;
  JoinRelationSet& right_set;

  //! The cost of the join node. The cost is stored here so that the cost of
  //! a join node stays in sync with how the join node is constructed. Storing
  //! the cost in an unordered_set in the cost model is error prone. If the plan
  //! enumerator join node is updated and not the cost model the whole Join
  //! Order Optimizer can start exhibiting undesired behavior.
  double cost;
  //! used only to populate logical operators with estimated cardinalities after
  //! the best join plan has been found.
  idx_t cardinality = DConstants::INVALID_INDEX;
};

}  // namespace duckdb
