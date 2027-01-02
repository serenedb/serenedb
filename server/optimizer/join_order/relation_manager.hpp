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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "server/optimizer/join_order/cardinality_estimator.hpp"
#include "server/optimizer/join_order/join_relation_set.hpp"
#include "server/optimizer/join_order/operator.hpp"
#include "server/optimizer/relation_statistics/helper.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/visitor.hpp"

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
                     RelationStats stats)
    : op(op), parent(parent), stats(std::move(stats)) {}

 public:
  LogicalOperator& op;
  optional_ptr<LogicalOperator> parent;
  RelationStats stats;
};

class RelationManager {
 public:
  explicit RelationManager(ClientContext& context) : context(context) {}

 public:
  idx_t NumRelations() { return relations.size(); }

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
  //! Extract the relations a filter reads, false if it has to stay where it is
  bool ExtractMovableFilter(const Expression& filter,
                            irs::containers::FlatHashSet<RelationIndex>& read);
  bool TryNormalizeBinding(ColumnBinding binding,
                           ColumnBinding& normalized) const;
  bool HasCompleteStats() const { return stats_complete; }
  bool AddRelation(LogicalOperator& op, optional_ptr<LogicalOperator> parent,
                   const RelationStats& stats);
  //! Add an unnest relation which can come from a logical unnest or a logical
  //! get which has an unnest function
  bool AddRelationWithChildren(
    JoinOrderOptimizer& optimizer, LogicalOperator& op,
    LogicalOperator& input_op, optional_ptr<LogicalOperator> parent,
    RelationStats& child_stats, ChildSelections& selections,
    std::vector<std::reference_wrapper<LogicalOperator>>& datasource_filters);
  std::vector<std::unique_ptr<SingleJoinRelation>> GetRelations() {
    return std::move(relations);
  }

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
