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

#include "iresearch/planner/operator/logical_distinct.hpp"

#include <absl/strings/str_join.h>

namespace duckdb {

LogicalDistinct::LogicalDistinct(
  std::vector<std::unique_ptr<Expression>> targets, DistinctType distinct_type)
  : LogicalOperator(LogicalOperatorType::LOGICAL_DISTINCT),
    distinct_type(distinct_type),
    distinct_targets(std::move(targets)) {}

InsertionOrderPreservingMap<std::string> LogicalDistinct::ParamsToString()
  const {
  auto result = LogicalOperator::ParamsToString();
  if (!distinct_targets.empty()) {
    result["Distinct Targets"] =
      absl::StrJoin(distinct_targets, "\n", ExpressionNameFormatter());
  }
  SetParamsEstimatedCardinality(result);
  return result;
}

void LogicalDistinct::ResolveTypes() { types = children[0]->types; }

}  // namespace duckdb
