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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class LogicalRecursiveCTE;
class Optimizer;

//! The PartialAggregatePushdown optimizer pushes partial aggregate states below
//! joins when this can reduce join work
class PartialAggregatePushdown : public LogicalOperatorVisitor {
 public:
  explicit PartialAggregatePushdown(Optimizer& optimizer);

  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;

 private:
  //! Inline projection chains between the aggregate and comparison join.
  bool FuseInterveningProjections(LogicalOperator& op);
  //! Double-eager (Yan & Larson "eager group-by-count"): pre-aggregate BOTH
  //! join inputs by the join key and reconstruct aggregates above by repeating
  //! each side's state by the other side's row count.
  bool TryDoubleEagerPushdown(std::unique_ptr<LogicalOperator>& op);
  //! Pre-aggregate count on the non-preserved side of a LEFT or RIGHT join.
  bool TryOwnerOuterCountPushdown(std::unique_ptr<LogicalOperator>& op);
  //! One-sided eager group-by: push a partial aggregate (via state export)
  //! below the join on one side only.
  bool TryPushdownAggregate(std::unique_ptr<LogicalOperator>& op);
  bool TryPullUpKeyJoin(std::unique_ptr<LogicalOperator>& op);
  void CollectRecurringKeys(const LogicalRecursiveCTE& cte);
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

 private:
  Optimizer& optimizer;
  column_binding_map_t<ColumnBinding> replacement_map;
  irs::containers::FlatHashSet<TableIndex> final_projections;
  irs::containers::FlatHashMap<TableIndex, std::vector<idx_t>> recurring_keys;
};

}  // namespace duckdb
