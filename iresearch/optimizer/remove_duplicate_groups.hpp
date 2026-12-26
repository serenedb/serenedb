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

#include "iresearch/common/reference_map.hpp"
#include "iresearch/optimizer/remove_unused_columns.hpp"
#include "iresearch/planner/expression.hpp"

namespace duckdb {

class LogicalAggregate;
class LogicalProjection;
class Optimizer;

//! Removes same-binding duplicate groups (e.g. from Deliminator /
//! RemoveUnusedColumns) and groups that are deterministic functions of a
//! sibling column-ref group (e.g. `GROUP BY x, x-1, cast(x AS BIGINT)`). The
//! latter are recomputed in a projection above.
class RemoveDuplicateGroups : public BaseColumnPruner {
 public:
  explicit RemoveDuplicateGroups(Optimizer& optimizer);

  void VisitOperator(LogicalOperator& op) override;

 private:
  void VisitAggregate(LogicalAggregate& aggr);

 private:
  Optimizer& optimizer;
  //! Stored expressions (kept around so we don't have dangling pointers)
  std::vector<std::unique_ptr<Expression>> stored_expressions;
  //! Filled by VisitAggregate, consumed by VisitOperator post-recursion when we
  //! own the slot.
  reference_map_t<LogicalAggregate, std::unique_ptr<LogicalProjection>>
    pending_projections;
};

}  // namespace duckdb
