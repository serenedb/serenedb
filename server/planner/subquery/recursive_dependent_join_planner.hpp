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

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/operator/join_type.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/subquery/flatten_dependent_join.hpp"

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
    const irs::containers::FlatHashSet<TableIndex>& left_bindings,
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
    std::unique_ptr<Expression>* expr_ptr) override {
    VisitExpressionChildren(expr);
    return binder.PlanSubquery(expr, root);
  }

  std::unique_ptr<LogicalOperator> root;
  Binder& binder;
  conditions_t throwing_conditions;
  reference_memo_t<LogicalOperator, bool> needs_planning;
};

}  // namespace duckdb
