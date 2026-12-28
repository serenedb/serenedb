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

#include <vector>

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

class FilterPullup {
 public:
  explicit FilterPullup(ClientContext& context, bool pullup = false)
    : context(context), can_pullup(pullup) {}

  //! Perform filter pullup
  std::unique_ptr<LogicalOperator> Rewrite(std::unique_ptr<LogicalOperator> op);

 private:
  ClientContext& context;
  std::vector<std::unique_ptr<Expression>> filters_expr_pullup;

  // only pull up filters when there is a fork
  bool can_pullup = false;

 private:
  // Generate logical filters pulled up
  std::unique_ptr<LogicalOperator> GeneratePullupFilter(
    std::unique_ptr<LogicalOperator> child,
    std::vector<std::unique_ptr<Expression>>& expressions);

  //! Pull up a LogicalFilter op
  std::unique_ptr<LogicalOperator> PullupFilter(
    std::unique_ptr<LogicalOperator> op);
  //! Pull up filter in a LogicalProjection op
  std::unique_ptr<LogicalOperator> PullupProjection(
    std::unique_ptr<LogicalOperator> op);
  //! Pull up filter in a LogicalCrossProduct op
  std::unique_ptr<LogicalOperator> PullupCrossProduct(
    std::unique_ptr<LogicalOperator> op);
  //! Pullup a filter in a LogicalJoin
  std::unique_ptr<LogicalOperator> PullupJoin(
    std::unique_ptr<LogicalOperator> op);
  //! Pullup filter in a left join
  std::unique_ptr<LogicalOperator> PullupFromLeft(
    std::unique_ptr<LogicalOperator> op);
  //! Pullup filter in an inner join
  std::unique_ptr<LogicalOperator> PullupInnerJoin(
    std::unique_ptr<LogicalOperator> op);
  //! Pullup filter through a distinct
  std::unique_ptr<LogicalOperator> PullupDistinct(
    std::unique_ptr<LogicalOperator> op);
  //! Pullup filter in LogicalIntersect or LogicalExcept op
  std::unique_ptr<LogicalOperator> PullupSetOperation(
    std::unique_ptr<LogicalOperator> op);
  //! Pullup filter in both sides of a join
  std::unique_ptr<LogicalOperator> PullupBothSide(
    std::unique_ptr<LogicalOperator> op);

  //! Finish pull up at this operator
  std::unique_ptr<LogicalOperator> FinishPullup(
    std::unique_ptr<LogicalOperator> op);
  void RewriteChild(LogicalOperator& op, idx_t child_index);
  //! special treatment for SetOperations and projections
  void ProjectSetOperation(LogicalProjection& proj);

};  // end FilterPullup

}  // namespace duckdb
