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

#include "server/function/aggregate_function.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class Optimizer;
class BaseStatistics;
class BoundAggregateExpression;
class LogicalAggregate;

//! Rewrites aggregates that require multiple aggregate stages. Compatible
//! branches share their input through a CTE and are joined on the original
//! group keys.
class MultiStageAggregateRewriter : public LogicalOperatorVisitor {
 public:
  MultiStageAggregateRewriter(Optimizer& optimizer, bool rewrite_distinct)
    : optimizer(optimizer), rewrite_distinct(rewrite_distinct) {}

  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;

 private:
  bool TryRewrite(std::unique_ptr<LogicalOperator>& op);

 private:
  Optimizer& optimizer;
  const bool rewrite_distinct;
  column_binding_map_t<ColumnBinding> replacement_map;
};

}  // namespace duckdb
