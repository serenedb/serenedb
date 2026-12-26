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

#include "iresearch/planner/operator/logical_positional_join.hpp"

namespace duckdb {

LogicalPositionalJoin::LogicalPositionalJoin(
  std::unique_ptr<LogicalOperator> left, std::unique_ptr<LogicalOperator> right)
  : LogicalUnconditionalJoin(LogicalOperatorType::LOGICAL_POSITIONAL_JOIN,
                             std::move(left), std::move(right)) {
  SetEstimatedCardinality(std::max(children[0]->estimated_cardinality,
                                   children[1]->estimated_cardinality));
}

std::unique_ptr<LogicalOperator> LogicalPositionalJoin::Create(
  std::unique_ptr<LogicalOperator> left,
  std::unique_ptr<LogicalOperator> right) {
  if (left->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
    return right;
  }
  if (right->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
    return left;
  }
  return std::make_unique<LogicalPositionalJoin>(std::move(left),
                                                 std::move(right));
}

}  // namespace duckdb
