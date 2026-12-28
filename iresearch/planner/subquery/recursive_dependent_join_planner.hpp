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

#include "iresearch/common/enums/join_type.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/subquery/flatten_dependent_join.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

class Binder;
class JoinSide;
class LogicalJoin;

/*
 * Recursively plan subqueries and flatten dependent joins from outermost to
 * innermost (like peeling an onion).
 */
class RecursiveDependentJoinPlanner : public LogicalOperatorVisitor {
 public:
  static void Plan(Binder& binder, std::unique_ptr<LogicalOperator>& op);

 private:
  explicit RecursiveDependentJoinPlanner(Binder& binder) : binder(binder) {}
  static bool TryRewritePairDependentJoinCondition(
    Binder& binder, std::unique_ptr<LogicalOperator>& op,
    BindingReplacementGraph& replacements);
  static bool CanRewritePairDependentJoinCondition(LogicalOperator& op);
  static std::unique_ptr<LogicalOperator> PlanPairDependentLateralJoin(
    Binder& binder, std::unique_ptr<LogicalOperator> left,
    std::unique_ptr<LogicalOperator> right,
    std::unique_ptr<Expression> condition,
    const irs::containers::NodeHashSet<TableIndex>& left_bindings,
    JoinType join_type);
  BindingReplacementGraph PlanOperator(std::unique_ptr<LogicalOperator>& op);
  void PlanChildren(std::unique_ptr<LogicalOperator>& op,
                    BindingReplacementGraph& replacements);
  BindingReplacementGraph PlanAnyJoinCondition(
    std::unique_ptr<LogicalOperator>& op);
  BindingReplacementGraph NormalizeJoinConditionOperands(
    std::unique_ptr<LogicalOperator>& op);
  void PlanJoinChildFilters(LogicalOperator& op);
  void PlanJoinExpressions(LogicalOperator& op);
  void PlanJoinSubqueries(LogicalJoin& join, std::unique_ptr<Expression>& expr,
                          JoinSide uncorrelated_side);
  bool NeedsPlanning(LogicalOperator& op);
  void RegisterCTEs(LogicalOperator& op);
  std::unique_ptr<Expression> VisitReplace(
    BoundSubqueryExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

  std::unique_ptr<LogicalOperator> root;
  Binder& binder;
  conditions_t throwing_conditions;
  reference_map_t<LogicalOperator, bool> needs_planning;
};

}  // namespace duckdb
