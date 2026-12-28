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

#include "server/parser/tree_delete.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class Optimizer;
class BoundColumnRefExpression;

//! The ColumnLifetimeAnalyzer optimizer traverses the logical operator tree and
//! ensures that columns are removed from the plan when no longer required
class ColumnLifetimeAnalyzer : public LogicalOperatorVisitor {
 public:
  explicit ColumnLifetimeAnalyzer(Optimizer& optimizer_p,
                                  LogicalOperator& root_p, bool is_root = false)
    : optimizer(optimizer_p), root(root_p), everything_referenced(is_root) {}

  void VisitOperator(LogicalOperator& op) override;

 public:
  static void ExtractColumnBindings(const Expression& expr,
                                    std::vector<ColumnBinding>& bindings);

 protected:
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundReferenceExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

 private:
  Optimizer& optimizer;
  LogicalOperator& root;
  //! Whether or not all the columns are referenced. This happens in the case of
  //! the root expression (because the output implicitly refers all the columns
  //! below it)
  bool everything_referenced;
  //! The set of column references
  column_binding_set_t column_references;

 private:
  void VisitOperatorInternal(LogicalOperator& op);
  void StandardVisitOperator(LogicalOperator& op);
  void ExtractUnusedColumnBindings(const std::vector<ColumnBinding>& bindings,
                                   column_binding_set_t& unused_bindings);
  static void GenerateProjectionMap(std::vector<ColumnBinding> bindings,
                                    column_binding_set_t& unused_bindings,
                                    std::vector<ProjectionIndex>& map);
  void Verify(LogicalOperator& op);
  void AddVerificationProjection(std::unique_ptr<LogicalOperator>& child,
                                 std::vector<ProjectionIndex>& projection_map);
};

}  // namespace duckdb
