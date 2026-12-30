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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/optimizer/join_order/join_node.hpp"
#include "server/optimizer/join_order/join_predicate.hpp"
#include "server/optimizer/join_order/join_relation_set.hpp"
#include "server/optimizer/join_order/operator.hpp"
#include "server/optimizer/join_order/query_graph.hpp"
#include "server/optimizer/join_order/relation_manager.hpp"

namespace duckdb {

class QueryGraphEdges;

struct GenerateJoinRelation {
 public:
  GenerateJoinRelation(optional_ptr<JoinRelationSet> set,
                       std::unique_ptr<LogicalOperator> op_p)
    : set(set), op(std::move(op_p)) {}

 public:
  optional_ptr<JoinRelationSet> set;
  std::unique_ptr<LogicalOperator> op;
};

//! The QueryGraphManager manages the process of extracting the reorderable and
//! nonreorderable operations from the logical plan and creating the
//! intermediate structures needed by the plan enumerator. When the plan
//! enumerator finishes, the Query Graph Manger can then recreate the logical
//! plan.
class QueryGraphManager {
 public:
  explicit QueryGraphManager(ClientContext& context)
    : context(context), relation_manager(context) {}

 public:
  //! Extract the join relations, optimizing non-reoderable relations when
  //! encountered
  bool Build(JoinOrderOptimizer& optimizer, LogicalOperator& op);
  //! Reconstruct the logical plan using the plan found by the plan enumerator
  std::unique_ptr<LogicalOperator> Reconstruct(
    std::unique_ptr<LogicalOperator> plan);
  //! Plan enumerator may not find a full plan and therefore will need to create
  //! cross  products to create edges.
  void CreateQueryGraphCrossProduct(JoinRelationSet& left,
                                    JoinRelationSet& right);
  //! Add the explicit cross-product edges required to connect the predicate
  //! graph.
  bool ActivateRequiredCrossProducts();
  //! Whether the predicate graph still has disconnected components.
  bool RequiresCrossProduct() const;
  bool IsConnectionApplicable(const NeighborInfo& connection,
                              const JoinRelationSet& left,
                              const JoinRelationSet& right) const;
  bool IsJoinOrderCandidate(optional_ptr<JoinOrderOperator> selected_operator,
                            bool generated_cross_product, JoinRelationSet& left,
                            JoinRelationSet& right);
  bool CanCreateCrossProduct(const JoinRelationSet& left,
                             const JoinRelationSet& right) const;

  //! Get a reference to the QueryGraphEdges structure that stores edges between
  //! nodes and hypernodes.
  const QueryGraphEdges& GetQueryGraphEdges() const { return query_graph; }
  const JoinPredicateModel& GetPredicateModel() const {
    return predicate_model;
  }
  JoinRelationSet& GetTotalRelation();

 private:
  void GetColumnBinding(const Expression& expression, ColumnBinding& binding);
  void GetEquivalenceBinding(const Expression& expression,
                             ColumnBinding& binding);

  void BindFilterEndpoints();
  void CreateHyperGraphEdges();

  //! Build the normalized predicate model after filter endpoints and stats
  //! bindings are populated.
  void BuildPredicateModel();
  void BuildInnerCompanionSets();
  reference_set_t<const LogicalOperator> ClearExtractedExpressions();
  idx_t FindGraphComponent(RelationIndex relation);
  idx_t GetGraphComponent(RelationIndex relation) const;
  void ConnectGraphComponents(const JoinRelationSet& left,
                              const JoinRelationSet& right);

  GenerateJoinRelation GenerateJoins(
    std::vector<std::unique_ptr<LogicalOperator>>& extracted_relations,
    JoinRelationSet& set);

 public:
  ClientContext& context;
  //! manage relations and the logical operators they represent
  RelationManager relation_manager;
  //! A structure holding all the created JoinRelationSet objects
  JoinRelationSetManager set_manager;
  //! A map to store the optimal join plan found for a specific JoinRelationSet
  optional_ptr<
    const reference_map_t<JoinRelationSet, std::unique_ptr<DPJoinNode>>>
    plans;

 private:
  std::vector<std::reference_wrapper<LogicalOperator>> filter_operators;

  //! Filter information including the column_bindings that join filters
  //! used by the cardinality estimator to estimate distinct counts
  std::vector<std::unique_ptr<FilterInfo>> filters_and_bindings;
  std::vector<std::unique_ptr<JoinOrderOperator>> join_operators;
  //! For every relation the operators that need it to be complete
  std::vector<std::vector<std::reference_wrapper<const JoinOrderOperator>>>
    operators_of_relation;
  irs::containers::FlatHashSet<idx_t> operator_costing_predicates;
  irs::containers::FlatHashSet<idx_t> reconstructed_operators;
  std::vector<idx_t> inner_companion_roots;
  std::vector<idx_t> graph_component_roots;
  bool required_cross_products_activated = false;

  QueryGraphEdges query_graph;
  JoinPredicateModel predicate_model;
};

}  // namespace duckdb
