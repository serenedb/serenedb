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
#include "server/planner/binder.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

//! The LATERAL binder is responsible for binding an expression within a LATERAL
//! join
class LateralBinder : public ExpressionBinder {
 public:
  LateralBinder(Binder& binder, ClientContext& context)
    : ExpressionBinder(binder, context) {}

  bool HasCorrelatedColumns() const { return !correlated_columns.empty(); }

  static void ReduceExpressionDepth(LogicalOperator& op,
                                    const CorrelatedColumns& info);
  //! Insert a lateral scope around an already-bound subtree and return all
  //! correlations crossing the new scope.
  static CorrelatedColumns InsertLateralScope(
    LogicalOperator& op,
    const irs::containers::FlatHashSet<TableIndex>& lateral_bindings);
  static void ExtendLateralScope(
    LogicalOperator& op,
    const irs::containers::FlatHashSet<TableIndex>& lateral_bindings,
    CorrelatedColumns& correlated);

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression = false) override;

  std::string UnsupportedAggregateMessage() override {
    return "LATERAL join cannot contain aggregates!";
  }

 private:
  BindResult BindColumnRef(std::unique_ptr<ParsedExpression>& expr_ptr,
                           idx_t depth, bool root_expression);
  void ExtractCorrelatedColumns(const Expression& expr);

 private:
  CorrelatedColumns correlated_columns;
};

}  // namespace duckdb
