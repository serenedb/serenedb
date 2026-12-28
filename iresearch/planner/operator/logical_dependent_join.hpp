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

// logical_dependent_join represents a logical operator for lateral joins that
// is planned but not yet flattened
// This construct only exists during planning and should not exist in the plan
// once flattening is complete. Although the same information can be kept in the
// join itself, creating a new construct makes the code cleaner and easier to
// understand.

#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_join.hpp"

namespace duckdb {

class LogicalDependentJoin : public LogicalJoin {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_DEPENDENT_JOIN;

 public:
  explicit LogicalDependentJoin(JoinType type);

  //! The condition of the dependent join, if any
  std::unique_ptr<Expression> condition;
  //! The list of columns that have correlations with the right
  CorrelatedColumns correlated_columns;

  bool perform_delim = true;
  bool any_join = false;
  bool propagate_null_values = true;
  bool left_per_outer_row = false;
  //! The join is an EXACT NEAREST BY
  bool exact_nearest = false;
};

}  // namespace duckdb
