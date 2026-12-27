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

#include <utility>

#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class Optimizer;

struct ReplaceBinding {
  ReplaceBinding() {};
  ReplaceBinding(ColumnBinding old_binding, ColumnBinding new_binding)
    : old_binding(old_binding), new_binding(new_binding) {}
  ColumnBinding old_binding;
  ColumnBinding new_binding;
};

struct LHSBinding {
  LHSBinding() {};
  LHSBinding(ColumnBinding binding, LogicalType type_p)
    : binding(binding), type(std::move(type_p)) {}
  ColumnBinding binding;
  LogicalType type;
  Identifier alias;
};

//! The UnnestRewriterPlanUpdater updates column bindings after changing the
//! operator plan
class UnnestRewriterPlanUpdater : LogicalOperatorVisitor {
 public:
  UnnestRewriterPlanUpdater() {}
  //! Update each operator of the plan after moving an UNNEST into a projection
  void VisitOperator(LogicalOperator& op) override;
  //! Visit an expression and update its column bindings after moving and UNNEST
  //! into a projection
  void VisitExpression(std::unique_ptr<Expression>* expression) override;

  //! Contains all bindings that need to be updated
  std::vector<ReplaceBinding> replace_bindings;
  //! Stores the table index of the former child of the LOGICAL_UNNEST
  TableIndex overwritten_tbl_idx;
};

//! The UnnestRewriter optimizer traverses the logical operator tree and
//! rewrites duplicate eliminated joins that contain UNNESTs by moving the
//! UNNESTs into the projection of the SELECT
class UnnestRewriter {
 public:
  explicit UnnestRewriter(ClientContext& context) : context(context) {}
  //! Rewrite duplicate eliminated joins with UNNESTs
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);

 private:
  //! Find delim joins that contain an UNNEST
  void FindCandidates(
    std::unique_ptr<LogicalOperator>& root,
    std::unique_ptr<LogicalOperator>& op,
    std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>&
      candidates);
  //! Rewrite materialized CTEs that encode duplicate eliminated UNNEST joins
  bool RewriteCTECandidates(std::unique_ptr<LogicalOperator>& root,
                            std::unique_ptr<LogicalOperator>& op,
                            UnnestRewriterPlanUpdater& updater);
  //! Rewrite a materialized CTE that encodes one duplicate eliminated UNNEST
  //! join
  bool RewriteCTECandidate(std::unique_ptr<LogicalOperator>& root,
                           std::unique_ptr<LogicalOperator>& candidate,
                           UnnestRewriterPlanUpdater& updater);
  //! Rewrite a materialized CTE where the deduplicated input has already been
  //! inlined
  bool RewriteInlineCTEDedupCandidate(
    std::unique_ptr<LogicalOperator>& root,
    std::unique_ptr<LogicalOperator>& candidate,
    UnnestRewriterPlanUpdater& updater);
  //! Rewrite a delim join that contains an UNNEST
  bool RewriteCandidate(std::unique_ptr<LogicalOperator>& candidate);
  //! Update the bindings of the RHS sequence of LOGICAL_PROJECTION(s)
  void UpdateRHSBindings(std::unique_ptr<LogicalOperator>& plan,
                         std::unique_ptr<LogicalOperator>& candidate,
                         UnnestRewriterPlanUpdater& updater);
  //! Update the bindings of the BOUND_UNNEST expression of the LOGICAL_UNNEST
  void UpdateBoundUnnestBindings(UnnestRewriterPlanUpdater& updater,
                                 std::unique_ptr<LogicalOperator>& candidate);

  //! Store all delim columns of the delim join
  void GetDelimColumns(LogicalOperator& op);
  //! Store all LHS expressions of the LOGICAL_PROJECTION
  void GetLHSExpressions(LogicalOperator& op);

  ClientContext& context;
  //! Keep track of the delim columns to find the correct UNNEST column
  std::vector<ColumnBinding> delim_columns;
  //! Store the column bindings of the LHS child of the LOGICAL_DELIM_JOIN
  std::vector<LHSBinding> lhs_bindings;
  //! Stores the table index of the former child of the LOGICAL_UNNEST
  TableIndex overwritten_tbl_idx;
  //! The number of distinct columns to unnest
  idx_t distinct_unnest_count;
};

}  // namespace duckdb
