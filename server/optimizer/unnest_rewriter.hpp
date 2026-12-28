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

#include <utility>

#include "server/planner/operator/operator.hpp"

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
//! rewrites joins of the correlated rows with an UNNEST of their distinct keys
//! by moving the UNNEST into the projection of the SELECT
class UnnestRewriter {
 public:
  explicit UnnestRewriter(ClientContext& context) : context(context) {}
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);

 private:
  void RewriteCandidates(std::unique_ptr<LogicalOperator>& root,
                         std::unique_ptr<LogicalOperator>& op,
                         UnnestRewriterPlanUpdater& updater);
  void RewriteCandidate(std::unique_ptr<LogicalOperator>& root,
                        std::unique_ptr<LogicalOperator>& candidate,
                        UnnestRewriterPlanUpdater& updater);
  //! Update the bindings of the RHS sequence of LOGICAL_PROJECTION(s)
  void UpdateRHSBindings(std::unique_ptr<LogicalOperator>& plan,
                         std::unique_ptr<LogicalOperator>& candidate,
                         UnnestRewriterPlanUpdater& updater);
  //! Update the bindings of the BOUND_UNNEST expression of the LOGICAL_UNNEST
  void UpdateBoundUnnestBindings(UnnestRewriterPlanUpdater& updater,
                                 std::unique_ptr<LogicalOperator>& candidate);
  //! Store all LHS expressions of the LOGICAL_PROJECTION
  void GetLHSExpressions(LogicalOperator& op);

  ClientContext& context;
  //! The columns of the correlated rows that the UNNEST reads through the
  //! distinct keys
  std::vector<ColumnBinding> domain_columns;
  //! The column bindings of the correlated rows
  std::vector<LHSBinding> lhs_bindings;
  //! Stores the table index of the former child of the LOGICAL_UNNEST
  TableIndex overwritten_tbl_idx;
  //! The number of distinct columns to unnest
  idx_t distinct_unnest_count;
};

}  // namespace duckdb
