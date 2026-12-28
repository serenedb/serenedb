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

#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"

namespace duckdb {

//! The CommonAggregateOptimizer optimizer eliminates duplicate aggregates from
//! aggregate nodes
class CommonAggregateOptimizer : public LogicalOperatorVisitor {
 public:
  void VisitOperator(LogicalOperator& op) override;

 private:
  void StandardVisitOperator(LogicalOperator& op);
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;
  void ExtractCommonAggregates(LogicalAggregate& aggr);

 private:
  column_binding_map_t<ColumnBinding> aggregate_map;
};

}  // namespace duckdb
