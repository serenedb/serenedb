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

// logical_dependent_join represents a logical operator for lateral joins and
// correlated subqueries. It only exists during planning: flattening
// decorrelates its right side, and the rewrite to CTEs turns the flattened
// join into a comparison join

#include "server/planner/binder.hpp"
#include "server/planner/operator/comparison_join.hpp"

namespace duckdb {

class LogicalDependentJoin : public LogicalComparisonJoin {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_DEPENDENT_JOIN;

 public:
  explicit LogicalDependentJoin(JoinType join_type)
    : LogicalComparisonJoin(join_type,
                            LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {}

  //! The condition of the dependent join, if any
  std::unique_ptr<Expression> condition;
  //! The list of columns that have correlations with the right
  CorrelatedColumns correlated_columns;
  std::unique_ptr<Expression> value;

  bool deduplicate = true;
  bool any_join = false;
  bool reads_unkeyed_columns = false;
  bool left_per_outer_row = false;
  bool exact_nearest = false;
  bool right_per_outer_row = false;

  TableIndex domain_index;
  std::vector<std::unique_ptr<Expression>> domain_columns;

 public:
  bool IsFlattened() const { return domain_index.IsValid(); }
  static std::unique_ptr<LogicalComparisonJoin> ToComparisonJoin(
    std::unique_ptr<LogicalDependentJoin> join);
};

}  // namespace duckdb
