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

#include "iresearch/common/reference_map.hpp"
#include "iresearch/optimizer/join_order/cardinality_estimator.hpp"
#include "iresearch/optimizer/join_order/join_order_operator.hpp"
#include "iresearch/optimizer/join_order/join_relation_set.hpp"
#include "iresearch/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

class JoinOrderOptimizer;
class FilterInfo;

struct JoinOrderExtraction {
  std::vector<std::unique_ptr<FilterInfo>> filters;
  std::vector<std::unique_ptr<JoinOrderOperator>> join_operators;
};

//! Represents a single relation and any metadata accompanying that relation
struct SingleJoinRelation {
 public:
  SingleJoinRelation(LogicalOperator& op, optional_ptr<LogicalOperator> parent,
                     RelationStats stats);

 public:
  LogicalOperator& op;
  optional_ptr<LogicalOperator> parent;
  RelationStats stats;
};

class RelationManager {
 public:
  explicit RelationManager(ClientContext& context);

 public:
  idx_t NumRelations();

  bool ExtractJoinRelations(
    JoinOrderOptimizer& optimizer, LogicalOperator& input_op,
    std::vector<std::reference_wrapper<LogicalOperator>>& filter_operators,
    optional_ptr<LogicalOperator> parent = nullptr);

  //! for each join filter in the logical plan op, extract the relations that
  //! are referred to on both sides of the join filter, along with the tables &
  //! indexes.
  JoinOrderExtraction ExtractEdges(
    LogicalOperator& op,
    std::vector<std::reference_wrapper<LogicalOperator>>& filter_operators,
    JoinRelationSetManager& set_manager);

  //! Extract the set of relations referred to inside an expression
  bool ExtractBindings(const Expression& expression,
                       irs::containers::FlatHashSet<RelationIndex>& bindings);
  bool TryNormalizeBinding(ColumnBinding binding,
                           ColumnBinding& normalized) const;
  bool HasCompleteStats() const;
  bool AddRelation(LogicalOperator& op, optional_ptr<LogicalOperator> parent,
                   const RelationStats& stats);
  //! Add an unnest relation which can come from a logical unnest or a logical
  //! get which has an unnest function
  bool AddRelationWithChildren(
    JoinOrderOptimizer& optimizer, LogicalOperator& op,
    LogicalOperator& input_op, optional_ptr<LogicalOperator> parent,
    RelationStats& child_stats, optional_ptr<LogicalOperator> limit_op,
    std::vector<std::reference_wrapper<LogicalOperator>>& datasource_filters);
  std::vector<std::unique_ptr<SingleJoinRelation>> GetRelations();

  const std::vector<RelationStats> GetRelationStats();
  //! A mapping of base table index -> index into relations array (relation
  //! number)
  irs::containers::FlatHashMap<TableIndex, RelationIndex> relation_mapping;

 private:
  bool ExtractRelations(
    JoinOrderOptimizer& optimizer, LogicalOperator& input_op,
    std::vector<std::reference_wrapper<LogicalOperator>>& filter_operators,
    optional_ptr<LogicalOperator> parent, ChildSelections& selections);
  optional_ptr<JoinRelationSet> GetJoinRelations(
    column_binding_set_t& column_bindings, JoinRelationSetManager& set_manager);
  void GetColumnBindingsFromExpression(const Expression& expression,
                                       column_binding_set_t& column_bindings);
  void GetColumnBindingsFromOperator(LogicalOperator& op,
                                     column_binding_set_t& column_bindings);
  void BindToJoinInputs(FilterInfo& condition, LogicalComparisonJoin& join,
                        JoinRelationSetManager& set_manager);
  void RegisterRelationBindings(LogicalOperator& op, RelationIndex relation_id,
                                const RelationStats& stats);
  std::optional<RelationStats> AlignStatsWithRelationRoot(
    LogicalOperator& op, const RelationStats& stats);

 private:
  ClientContext& context;
  //! Set of all relations considered in the join optimizer
  std::vector<std::unique_ptr<SingleJoinRelation>> relations;
  reference_map_t<LogicalOperator, RelationIndex> operator_relations;
  column_binding_map_t<ColumnBinding> normalized_bindings;
  bool stats_complete = true;
  bool in_recursive_cte = false;
};

}  // namespace duckdb
