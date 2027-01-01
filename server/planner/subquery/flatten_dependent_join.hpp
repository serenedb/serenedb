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

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/subquery/rewrite_correlated_expressions.hpp"
#include "server/planner/subquery/unseen_empty_rows.hpp"

namespace duckdb {

class LogicalAggregate;
class LogicalComparisonJoin;
class LogicalCTERef;
class LogicalDependentJoin;
class LogicalJoin;

bool ReadsText(const Expression& expr);

using conditions_t = std::vector<std::reference_wrapper<const Expression>>;

bool ConditionsCross(const conditions_t& conditions, LogicalOperator& op);
conditions_t ThrowingConditionsBelow(const conditions_t& above,
                                     LogicalOperator& op);

//! The FlattenDependentJoins class is responsible for pushing the dependent
//! join down into the plan to create a flattened subquery
class FlattenDependentJoins {
 public:
  static std::unique_ptr<LogicalOperator> DecorrelateIndependent(
    Binder& binder, std::unique_ptr<LogicalOperator> plan);

 private:
  struct UnnestingState {
    explicit UnnestingState(std::vector<ColumnBinding> bindings_p)
      : bindings(std::move(bindings_p)) {}

    std::vector<ColumnBinding> bindings;
    BindingReplacementGraph replacement_graph;
  };
  struct DependentJoinOutput {
    std::vector<ColumnBinding> left_payload;
    std::vector<ColumnBinding> right_payload;
  };
  struct SubtreeAccess {
    bool correlated = false;
    bool volatile_expression = false;

    void Merge(const SubtreeAccess& other) {
      correlated = correlated || other.correlated;
      volatile_expression = volatile_expression || other.volatile_expression;
    }
  };

  FlattenDependentJoins(Binder& binder, const CorrelatedColumns& correlated,
                        bool deduplicate = true,
                        optional_ptr<FlattenDependentJoins> parent = nullptr);
  UnnestingState DecorrelateIndependentSubtree(
    std::unique_ptr<LogicalOperator>& plan);
  std::vector<ColumnBinding> CreateContiguousState(
    ColumnBinding base_binding) const;

  UnnestingState DecorrelateSubtree(std::unique_ptr<LogicalOperator>& plan,
                                    std::vector<ColumnBinding> state);
  UnnestingState DecorrelateSubtreeInternal(
    std::unique_ptr<LogicalOperator>& plan, std::vector<ColumnBinding> state);
  static void CreateDomainConditions(
    std::vector<JoinCondition>& conditions,
    const CorrelatedColumns& correlated_columns,
    const std::vector<ColumnBinding>& state, bool deduplicate);
  column_binding_map_t<ColumnBinding> GetCurrentBindings(
    const std::vector<ColumnBinding>& state) const;
  void RewriteCorrelatedBindings(LogicalOperator& op,
                                 const std::vector<ColumnBinding>& state);
  bool IsCorrelated(const Expression& expr) const;
  void InvalidateAccessCache() { access_cache.clear(); }
  //! Checks whether a subtree must be evaluated in this flattener's active
  //! domain.
  bool RequiresDomain(LogicalOperator& op) const;
  //! Checks whether a join's condition operands owned by the given side pin
  //! that child to the domain.
  bool JoinOperandRequiresDomain(LogicalOperator& op, idx_t side) const;
  SubtreeAccess GetSubtreeAccess(LogicalOperator& op) const;
  idx_t GetDomainKeyIndex(idx_t index) const;

  UnnestingState PushDownCorrelatedNode(std::unique_ptr<LogicalOperator>& plan);
  UnnestingState PushDownCorrelatedNode(std::unique_ptr<LogicalOperator>& plan,
                                        std::vector<ColumnBinding> state);
  UnnestingState AttachDomainToIndependentSubtree(
    std::unique_ptr<LogicalOperator>& plan);
  UnnestingState PushDownCorrelatedNodeInternal(
    std::unique_ptr<LogicalOperator>& plan, std::vector<ColumnBinding> state);
  bool VerifyUnnestingState(LogicalOperator& plan,
                            const UnnestingState& state) const;
  optional_ptr<const ColumnBinding> GetCorrelatedBase(
    const ColumnBinding& binding) const {
    return irs::FindIn(correlated_aliases, binding);
  }
  optional_idx GetCorrelatedIndex(const ColumnBinding& binding) const;
  void MergeCorrelatedAliases(const FlattenDependentJoins& source);
  void AddReplacementAliases(const BindingReplacementGraph& replacements);
  Binder& binder;
  column_binding_map_t<ColumnBinding> correlated_aliases;
  column_binding_map_t<CorrelatedAggregateReplacement> replacement_map;
  const CorrelatedColumns& correlated_columns;
  TableIndex domain_index;

  bool deduplicate;
  bool per_outer_row = false;
  aggregate_set_t unseen_empty_rows;
  optional_ptr<FlattenDependentJoins> parent;
  mutable reference_memo_t<LogicalOperator, SubtreeAccess> access_cache;
  void AppendCorrelatedColumns(
    std::vector<std::unique_ptr<Expression>>& expressions,
    const std::vector<ColumnBinding>& state, bool include_names) const;
  void AddDomainColumnsToGroup(LogicalAggregate& aggr,
                               const std::vector<ColumnBinding>& state) const;
  void AddCorrelatedFirstAggregates(
    LogicalAggregate& aggr, const std::vector<ColumnBinding>& state) const;
  std::vector<optional_idx> GetCTERefCorrelatedPositions(
    const LogicalCTERef& cteref) const;
  void AddCTERefJoinConditions(LogicalComparisonJoin& join,
                               const LogicalCTERef& cteref,
                               const std::vector<optional_idx>& positions,
                               const std::vector<ColumnBinding>& state) const;
  void AddCorrelatedJoinConditions(
    LogicalJoin& join, const std::vector<ColumnBinding>& left_state,
    const std::vector<ColumnBinding>& right_state) const;
  std::unique_ptr<LogicalCTERef> CreateDomainScan() const;
  std::vector<ColumnBinding> CreateDomainCrossProduct(
    std::unique_ptr<LogicalOperator>& plan,
    std::unique_ptr<LogicalCTERef> domain_scan) const;
  void PatchAccessingOperators(LogicalOperator& subtree_root,
                               TableIndex table_index,
                               const CorrelatedColumns& correlated_columns);
  UnnestingState PrepareDependentJoinLeft(
    std::unique_ptr<LogicalOperator>& plan, std::vector<ColumnBinding> state);
  UnnestingState PushDownChild(std::unique_ptr<LogicalOperator>& plan,
                               std::vector<ColumnBinding> state,
                               bool rewrite_parent = true, idx_t child_idx = 0);
  UnnestingState FinalizeDependentJoin(std::unique_ptr<LogicalOperator>& plan,
                                       UnnestingState outer_state,
                                       const UnnestingState& right_state,
                                       DependentJoinOutput output,
                                       TableIndex child_domain_index);
  LogicalProjection& ProjectLeft(LogicalDependentJoin& op,
                                 UnnestingState& outer_state);
  void NarrowStructKeys(LogicalDependentJoin& op, UnnestingState& outer_state);
  void KeyByRepresentation(LogicalDependentJoin& op,
                           UnnestingState& outer_state);
  void MaterializeCorrelatedAggregateRewrites(LogicalDependentJoin& op,
                                              UnnestingState& outer_state);
  UnnestingState AttachDomainToIndependentJoinLeft(
    std::unique_ptr<LogicalOperator>& plan);
  UnnestingState PushDownSingleCorrelatedChild(
    std::unique_ptr<LogicalOperator>& plan, std::vector<ColumnBinding> state,
    bool correlated_left);
  UnnestingState PushDownProjection(std::unique_ptr<LogicalOperator>& plan,
                                    std::vector<ColumnBinding> state);
  UnnestingState PushDownAggregate(std::unique_ptr<LogicalOperator>& plan,
                                   std::vector<ColumnBinding> state);
  UnnestingState PushDownCrossProduct(std::unique_ptr<LogicalOperator>& plan,
                                      std::vector<ColumnBinding> state);
  UnnestingState PushDownFullOuterJoin(std::unique_ptr<LogicalOperator>& plan,
                                       std::vector<ColumnBinding> state);
  UnnestingState PushDownJoin(std::unique_ptr<LogicalOperator>& plan,
                              std::vector<ColumnBinding> state);
  bool TryLiftProjectionAboveLimit(
    std::unique_ptr<LogicalOperator>& plan) const;
  UnnestingState PushDownLimit(std::unique_ptr<LogicalOperator>& plan,
                               std::vector<ColumnBinding> state);
  UnnestingState PushDownWindow(std::unique_ptr<LogicalOperator>& plan,
                                std::vector<ColumnBinding> state);
  void FixColumnPositions(std::unique_ptr<LogicalOperator>& plan) const;
  UnnestingState PushDownSetOperation(std::unique_ptr<LogicalOperator>& plan,
                                      std::vector<ColumnBinding> state);
  UnnestingState PushDownExpressionGet(std::unique_ptr<LogicalOperator>& plan,
                                       std::vector<ColumnBinding> state);
  UnnestingState PushDownDML(std::unique_ptr<LogicalOperator>& plan,
                             std::vector<ColumnBinding> state);
  UnnestingState PushDownGet(std::unique_ptr<LogicalOperator>& plan,
                             std::vector<ColumnBinding> state);
  UnnestingState PushDownCTE(std::unique_ptr<LogicalOperator>& plan,
                             std::vector<ColumnBinding> state);
  UnnestingState PushDownCTERef(std::unique_ptr<LogicalOperator>& plan);
};

}  // namespace duckdb
