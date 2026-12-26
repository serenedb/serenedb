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

#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

class ColumnAliasBinder;

//! The LATERAL binder is responsible for binding an expression within a LATERAL
//! join
class LateralBinder : public ExpressionBinder {
 public:
  LateralBinder(Binder& binder, ClientContext& context);

  bool HasCorrelatedColumns() const { return !correlated_columns.empty(); }

  bool IsLateralBinder() const override { return true; }

  static void ReduceExpressionDepth(LogicalOperator& op,
                                    const CorrelatedColumns& info);
  //! Insert a lateral scope around an already-bound subtree and return all
  //! correlations crossing the new scope.
  static CorrelatedColumns InsertLateralScope(
    LogicalOperator& op,
    const irs::containers::FlatHashSet<TableIndex>& lateral_bindings);

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression = false) override;

  std::string UnsupportedAggregateMessage() override;

 private:
  BindResult BindColumnRef(std::unique_ptr<ParsedExpression>& expr_ptr,
                           idx_t depth, bool root_expression);
  void ExtractCorrelatedColumns(Expression& expr);

 private:
  CorrelatedColumns correlated_columns;
};

}  // namespace duckdb
