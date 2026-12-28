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

#include "server/planner/operator/recursive_cte.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {

LogicalRecursiveCTE::LogicalRecursiveCTE()
  : LogicalCTE(LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {}

LogicalRecursiveCTE::LogicalRecursiveCTE(
  Identifier ctename_p, TableIndex table_index, idx_t column_count,
  bool union_all, std::vector<std::unique_ptr<Expression>> key_targets,
  std::unique_ptr<LogicalOperator> top, std::unique_ptr<LogicalOperator> bottom)
  : LogicalCTE(std::move(ctename_p), table_index, column_count, std::move(top),
               std::move(bottom), LogicalOperatorType::LOGICAL_RECURSIVE_CTE),
    union_all(union_all),
    key_targets(std::move(key_targets)) {}

InsertionOrderPreservingMap<std::string> LogicalRecursiveCTE::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["CTE Name"] = ctename.GetIdentifierName();
  result["Table Index"] = absl::StrCat(table_index.index);
  SetParamsEstimatedCardinality(result);
  return result;
}

std::vector<TableIndex> LogicalRecursiveCTE::GetTableIndex() const {
  return std::vector<TableIndex>{table_index};
}

std::string LogicalRecursiveCTE::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

void LogicalRecursiveCTE::ResolveTypes() {
  types = children[0]->types;

  if (payload_aggregates.empty()) {
    return;
  }

  irs::containers::FlatHashSet<ProjectionIndex> key_idx;
  for (auto& key_target : key_targets) {
    D_ASSERT(key_target->GetExpressionType() ==
             ExpressionType::BOUND_COLUMN_REF);
    auto& bound_ref = downCast<BoundColumnRefExpression>(*key_target);
    key_idx.insert(bound_ref.Binding().column_index);
  }

  idx_t pay_idx = 0;
  for (idx_t i = 0; i < types.size(); ++i) {
    if (key_idx.find(ProjectionIndex(i)) != key_idx.end()) {
      continue;
    }
    types[i] = payload_aggregates[pay_idx++]->GetReturnType();
  }
}

}  // namespace duckdb
