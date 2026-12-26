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

#include "iresearch/planner/operator/logical_dependent_join.hpp"

namespace duckdb {

LogicalDependentJoin::LogicalDependentJoin(JoinType join_type)
  : LogicalComparisonJoin(join_type,
                          LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {}

std::unique_ptr<LogicalComparisonJoin> LogicalDependentJoin::ToComparisonJoin(
  std::unique_ptr<LogicalDependentJoin> join) {
  auto result = std::make_unique<LogicalComparisonJoin>(join->join_type);
  result->conditions = std::move(join->conditions);
  result->mark_types = std::move(join->mark_types);
  result->children = std::move(join->children);
  LogicalJoin::MoveJoinState(*join, *result);
  return result;
}

}  // namespace duckdb
