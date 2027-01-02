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

#include "server/parser/group_by_node.hpp"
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
  enum class Expanded : uint8_t {
    //! A single set, and those with an aggregate that has to be lowered
    MANDATORY,
    //! Those with a DISTINCT aggregate, which becomes GROUP BYs
    DISTINCT,
    //! Those whose sets can be computed from each other
    SHARED,
    //! All that are left
    REST,
  };

  GroupingSetsOptimizer(Optimizer& optimizer, Expanded expanded)
    : optimizer(optimizer), expanded(expanded) {}

  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;
  bool LeavesSets() const { return leaves_sets; }

 private:
  bool ExpandsNow(const LogicalAggregate& aggr) const;
  bool TryCascade(std::unique_ptr<LogicalOperator>& op);
  void ExpandOverInput(std::unique_ptr<LogicalOperator>& op);
  std::unique_ptr<LogicalOperator> CreateBranch(
    const LogicalAggregate& aggr, const GroupingSet& grouping_set,
    std::unique_ptr<LogicalOperator> source, TableIndex groups,
    std::vector<std::unique_ptr<Expression>> values);
  std::unique_ptr<LogicalOperator> CreateRowBranch(
    const LogicalAggregate& aggr);
  std::unique_ptr<LogicalOperator> UnionBranches(
    const LogicalAggregate& aggr,
    std::vector<std::unique_ptr<LogicalOperator>> branches);

 private:
  Optimizer& optimizer;
  const Expanded expanded;
  bool leaves_sets = false;
  column_binding_map_t<ColumnBinding> replacement_map;
};

}  // namespace duckdb
