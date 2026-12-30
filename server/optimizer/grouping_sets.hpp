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

#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class Optimizer;

//! The GroupingSetsOptimizer rewrites aggregates over multiple grouping sets
//! (ROLLUP/CUBE/GROUPING SETS) into explicit aggregate branches. Compatible
//! aggregates use a cascade that combines exported states; other aggregates use
//! one branch per grouping set over a shared materialized input.
class GroupingSetsOptimizer : public LogicalOperatorVisitor {
 public:
  explicit GroupingSetsOptimizer(Optimizer& optimizer_p,
                                 bool mandatory_aggregate_lowering_p = false)
    : optimizer(optimizer_p),
      mandatory_aggregate_lowering(mandatory_aggregate_lowering_p) {}

  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;

 private:
  bool TryRewriteGroupingSets(std::unique_ptr<LogicalOperator>& op);
  bool TryExpandGroupingSets(std::unique_ptr<LogicalOperator>& op);
  void MapOutputs(const LogicalAggregate& aggr, TableIndex outputs);
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

 private:
  Optimizer& optimizer;
  bool mandatory_aggregate_lowering;
  column_binding_map_t<ColumnBinding> replacement_map;
};

}  // namespace duckdb
