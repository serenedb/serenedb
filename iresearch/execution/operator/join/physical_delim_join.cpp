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

#include "iresearch/execution/operator/join/physical_delim_join.hpp"
#include "iresearch/utils/down_cast.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalDelimJoin::PhysicalDelimJoin(
  PhysicalPlan& physical_plan, PhysicalOperatorType type,
  std::vector<LogicalType> types, PhysicalOperator& original_join,
  PhysicalOperator& distinct,
  const std::vector<std::reference_wrapper<const PhysicalOperator>>&
    delim_scans,
  idx_t estimated_cardinality, optional_idx delim_idx)
  : PhysicalOperator(physical_plan, type, std::move(types),
                     estimated_cardinality),
    join(original_join),
    distinct(downCast<PhysicalHashAggregate>(distinct)),
    delim_scans(delim_scans),
    delim_idx(delim_idx) {
  D_ASSERT(type == PhysicalOperatorType::LEFT_DELIM_JOIN ||
           type == PhysicalOperatorType::RIGHT_DELIM_JOIN);
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalDelimJoin::GetChildren() const {
  std::vector<std::reference_wrapper<const PhysicalOperator>> result;
  for (auto& child : children) {
    result.push_back(child.get());
  }
  result.push_back(join);
  result.push_back(distinct);
  return result;
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalDelimJoin::GetSources() const {
  return join.GetSources();
}

InsertionOrderPreservingMap<std::string> PhysicalDelimJoin::ParamsToString()
  const {
  auto result = join.ParamsToString();
  result["Delim Index"] = absl::StrCat(delim_idx.GetIndex());
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
