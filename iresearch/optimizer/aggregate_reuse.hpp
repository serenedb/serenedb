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
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class LogicalMaterializedCTE;
class Optimizer;

//! Reuses grouped aggregate work already available through SEMI joins or
//! materialized CTEs.
class AggregateReuseOptimizer : public LogicalOperatorVisitor {
 public:
  explicit AggregateReuseOptimizer(Optimizer& optimizer);

  void CollectCTEs(LogicalOperator& op);
  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;

 private:
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expression,
    std::unique_ptr<Expression>* expression_ptr) override;
  bool TryReuseSemiAggregate(std::unique_ptr<LogicalOperator>& op);
  bool TryReuseMaterializedAggregate(std::unique_ptr<LogicalOperator>& op);

 private:
  Optimizer& optimizer;
  column_binding_map_t<ColumnBinding> replacement_map;
  irs::containers::FlatHashMap<idx_t,
                               std::reference_wrapper<LogicalMaterializedCTE>>
    cte_definitions;
};

}  // namespace duckdb
